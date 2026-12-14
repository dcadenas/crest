//! Non-blocking POSIX self-pipe used by background threads to wake `crestd`'s `poll(2)` loop.

use std::io;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;

/// Write half of a non-blocking wakeup pipe.
#[derive(Debug, Clone)]
pub(crate) struct WakeupSender(Arc<OwnedFd>);

/// Read half of a non-blocking wakeup pipe.
#[derive(Debug)]
pub(crate) struct WakeupReceiver(OwnedFd);

/// Create a non-blocking, close-on-exec wakeup pipe pair.
pub(crate) fn pipe() -> io::Result<(WakeupSender, WakeupReceiver)> {
    let mut fds = [0_i32; 2];
    // SAFETY: `fds` is a valid 2-element array for `pipe(2)`.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: Both descriptors were just created by `pipe(2)` and are uniquely owned here.
    let (read_fd, write_fd) =
        unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    configure_fd(read_fd.as_raw_fd())?;
    configure_fd(write_fd.as_raw_fd())?;
    Ok((WakeupSender(Arc::new(write_fd)), WakeupReceiver(read_fd)))
}

fn configure_fd(fd: RawFd) -> io::Result<()> {
    // SAFETY: `fd` is a valid open pipe descriptor.
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if fd_flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is valid and `FD_CLOEXEC` is a valid `F_SETFD` flag.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a valid open pipe descriptor.
    let status_flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if status_flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is valid and `O_NONBLOCK` is a valid `F_SETFL` flag.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, status_flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl WakeupSender {
    /// Wake the daemon event loop. Safe to call from any thread; coalesces pending wakeups.
    pub(crate) fn wake(&self) {
        let byte: u8 = 1;
        loop {
            // SAFETY: `self.0` is an open pipe write fd and `byte` points to 1 readable byte.
            let written = unsafe {
                libc::write(
                    self.0.as_raw_fd(),
                    (&raw const byte).cast::<libc::c_void>(),
                    1,
                )
            };
            if written >= 0 {
                return;
            }
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return;
            }
        }
    }
}

impl WakeupReceiver {
    pub(crate) fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }

    /// Drain all pending wakeup bytes without blocking.
    pub(crate) fn drain(&self) {
        let mut buf = [0_u8; 64];
        loop {
            // SAFETY: `self.0` is an open non-blocking pipe read fd and `buf` is 64 writable bytes.
            let n = unsafe {
                libc::read(
                    self.0.as_raw_fd(),
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if n > 0 {
                continue;
            }
            if n == 0 {
                return;
            }
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return;
            }
        }
    }
}

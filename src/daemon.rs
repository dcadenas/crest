//! Foreground NDJSON Unix-socket daemon (`crestd`).

use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use thiserror::Error;

use crate::rex::RexClient;
use crate::service::{CrestService, RpcRequest, RpcResponse};
use crate::store::{Store, StoreError};
use crate::test_fault;

/// Errors starting or running `crestd`.
#[derive(Debug, Error)]
pub enum DaemonError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("daemon socket error: {0}")]
    Io(#[from] io::Error),
    #[error("daemon socket `{0}` already served by another crestd process")]
    AlreadyRunning(String),
}

/// Configuration for `crestd`.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub socket_path: std::path::PathBuf,
    pub db_path: std::path::PathBuf,
    pub rex_socket_path: std::path::PathBuf,
    pub tick_interval: Duration,
    pub observe_timeout: Duration,
}

/// Run the foreground daemon loop until `shutdown` becomes true.
///
/// # Errors
///
/// Returns [`DaemonError`] if the store cannot open/recover or the socket cannot bind.
pub fn run(config: &DaemonConfig, shutdown: &Arc<AtomicBool>) -> Result<(), DaemonError> {
    let store = Store::open(&config.db_path)?;
    let rex = RexClient::new(&config.rex_socket_path, Duration::from_secs(5));
    let mut service = CrestService::new(store, rex, config.observe_timeout);
    service.startup_recover()?;

    prepare_socket_path(&config.socket_path)?;
    let listener = UnixListener::bind(&config.socket_path)?;
    listener.set_nonblocking(true)?;
    test_fault::pause("daemon_bound");

    let mut last_tick = Instant::now();

    while !shutdown.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                // Inherited nonblocking mode must be cleared on accepted streams before BufReader::read_line.
                if let Err(err) = handle_connection(stream, &mut service) {
                    eprintln!("crestd connection error: {err}");
                }
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(15));
            }
            Err(err) => {
                eprintln!("crestd accept error: {err}");
                thread::sleep(Duration::from_millis(25));
            }
        }

        if last_tick.elapsed() >= config.tick_interval {
            service.tick();
            last_tick = Instant::now();
        }
    }

    let _ = fs::remove_file(&config.socket_path);
    Ok(())
}

fn prepare_socket_path(socket_path: &Path) -> Result<(), DaemonError> {
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    if socket_path.exists() {
        if UnixStream::connect(socket_path).is_ok() {
            return Err(DaemonError::AlreadyRunning(
                socket_path.display().to_string(),
            ));
        }
        fs::remove_file(socket_path)?;
    }
    Ok(())
}

fn handle_connection(mut stream: UnixStream, service: &mut CrestService) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;

    let mut line = String::new();
    {
        let mut reader = BufReader::new(stream.try_clone()?);
        reader.read_line(&mut line)?;
    }

    let response = if line.trim().is_empty() {
        RpcResponse::failure("empty_request", "expected one NDJSON request line")
    } else {
        match serde_json::from_str::<RpcRequest>(&line) {
            Ok(req) => service.handle_request(&req),
            Err(err) => RpcResponse::failure("malformed_request", err.to_string()),
        }
    };

    let mut encoded = serde_json::to_vec(&response).unwrap_or_else(|err| {
        format!("{{\"ok\":false,\"error\":{{\"code\":\"internal_error\",\"message\":\"{err}\"}}}}")
            .into_bytes()
    });
    encoded.push(b'\n');
    stream.write_all(&encoded)?;
    stream.flush()?;
    Ok(())
}

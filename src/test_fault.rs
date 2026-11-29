//! Allowlisted deterministic fault rendezvous points for subprocess `SIGKILL` tests.

use std::env;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;

const POINTS_ENV: &str = "CREST_TEST_FAULT_POINTS";
const SOCKET_ENV: &str = "CREST_TEST_FAULT_SOCKET";

/// Pause at an explicitly enabled fault point until the test harness releases or kills us.
#[doc(hidden)]
pub fn pause(point: &str) {
    let Some(points) = env::var_os(POINTS_ENV) else {
        return;
    };
    let enabled = points
        .to_string_lossy()
        .split(',')
        .any(|configured| configured == point);
    if !enabled {
        return;
    }
    let socket = env::var_os(SOCKET_ENV)
        .unwrap_or_else(|| panic!("{SOCKET_ENV} is required when `{point}` is activated"));
    let mut stream = UnixStream::connect(socket)
        .unwrap_or_else(|err| panic!("test fault `{point}` could not connect: {err}"));
    stream
        .write_all(format!("{point}\n").as_bytes())
        .unwrap_or_else(|err| panic!("test fault `{point}` could not announce: {err}"));
    let mut release = [0_u8; 1];
    stream
        .read_exact(&mut release)
        .unwrap_or_else(|err| panic!("test fault `{point}` was not released: {err}"));
}

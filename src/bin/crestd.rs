//! `crestd` — foreground durable coordination daemon for Rex.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crest::daemon::{self, DaemonConfig};
use crest::paths::CrestPaths;

static SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_sig: libc::c_int) {
    SHUTDOWN.store(true, Ordering::Relaxed);
}

fn install_signal_handlers() {
    // SAFETY: `handle_signal` only stores to an `AtomicBool`, which is async-signal-safe.
    unsafe {
        libc::signal(
            libc::SIGINT,
            handle_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGTERM,
            handle_signal as *const () as libc::sighandler_t,
        );
    }
}

fn main() -> ExitCode {
    let paths = CrestPaths::from_env();
    let mut config = DaemonConfig {
        socket_path: paths.socket_path,
        db_path: paths.db_path,
        rex_socket_path: paths.rex_socket_path,
        tick_interval: Duration::from_millis(100),
        observe_timeout: Duration::from_millis(500),
    };

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--socket" => {
                if let Some(v) = args.next() {
                    config.socket_path = PathBuf::from(v);
                } else {
                    eprintln!("--socket requires a path");
                    return ExitCode::from(2);
                }
            }
            "--db" => {
                if let Some(v) = args.next() {
                    config.db_path = PathBuf::from(v);
                } else {
                    eprintln!("--db requires a path");
                    return ExitCode::from(2);
                }
            }
            "--rex-socket" => {
                if let Some(v) = args.next() {
                    config.rex_socket_path = PathBuf::from(v);
                } else {
                    eprintln!("--rex-socket requires a path");
                    return ExitCode::from(2);
                }
            }
            "--tick-ms" => match args.next().and_then(|v| v.parse::<u64>().ok()) {
                Some(ms) if ms > 0 => config.tick_interval = Duration::from_millis(ms),
                _ => {
                    eprintln!("--tick-ms requires a positive integer");
                    return ExitCode::from(2);
                }
            },
            "--observe-ms" => {
                if let Some(ms) = args.next().and_then(|v| v.parse::<u64>().ok()) {
                    config.observe_timeout = Duration::from_millis(ms);
                } else {
                    eprintln!("--observe-ms requires an integer >= 0");
                    return ExitCode::from(2);
                }
            }
            "--version" | "-V" => {
                println!("crestd {}", env!("CARGO_PKG_VERSION"));
                return ExitCode::SUCCESS;
            }
            "--help" | "-h" => {
                println!(
                    "crestd [--socket PATH] [--db PATH] [--rex-socket PATH] [--tick-ms MS] [--observe-ms MS]"
                );
                return ExitCode::SUCCESS;
            }
            other => {
                eprintln!("unknown flag `{other}`");
                return ExitCode::from(2);
            }
        }
    }

    install_signal_handlers();
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_clone = Arc::clone(&shutdown);
    std::thread::spawn(move || {
        while !SHUTDOWN.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(50));
        }
        shutdown_clone.store(true, Ordering::Relaxed);
    });

    match daemon::run(&config, &shutdown) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("crestd error: {err}");
            ExitCode::FAILURE
        }
    }
}

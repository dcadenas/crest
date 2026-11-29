//! `crestd` — foreground durable coordination daemon for Rex.

use std::env;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crest::daemon::{self, DaemonConfig};
use crest::paths::CrestPaths;
use crest::store::Store;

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

#[derive(Debug, PartialEq, Eq)]
enum ParsedAction {
    Help,
    Version,
    Run {
        config: DaemonConfig,
        migrate_only: bool,
        rex_wait_ms: u64,
    },
}

fn parse_cli(
    args: impl IntoIterator<Item = String>,
    paths: CrestPaths,
) -> Result<ParsedAction, String> {
    let mut config =
        DaemonConfig::with_defaults(paths.socket_path, paths.db_path, paths.rex_socket_path);
    let mut migrate_only = false;
    let mut rex_wait_ms: u64 = 0;

    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--socket" => {
                config.socket_path = PathBuf::from(
                    iter.next()
                        .ok_or_else(|| "--socket requires a path".to_string())?,
                );
            }
            "--db" => {
                config.db_path = PathBuf::from(
                    iter.next()
                        .ok_or_else(|| "--db requires a path".to_string())?,
                );
            }
            "--rex-socket" => {
                config.rex_socket_path = PathBuf::from(
                    iter.next()
                        .ok_or_else(|| "--rex-socket requires a path".to_string())?,
                );
            }
            "--tick-ms" => {
                let raw = iter
                    .next()
                    .ok_or_else(|| "--tick-ms requires a positive integer".to_string())?;
                let ms = raw
                    .parse::<u64>()
                    .ok()
                    .filter(|v| *v > 0)
                    .ok_or_else(|| "--tick-ms requires a positive integer".to_string())?;
                config.tick_interval = Duration::from_millis(ms);
            }
            "--observe-ms" => {
                let raw = iter
                    .next()
                    .ok_or_else(|| "--observe-ms requires an integer >= 0".to_string())?;
                let ms = raw
                    .parse::<u64>()
                    .map_err(|_| "--observe-ms requires an integer >= 0".to_string())?;
                config.observe_timeout = Duration::from_millis(ms);
            }
            "--rex-wait-ms" => {
                let raw = iter
                    .next()
                    .ok_or_else(|| "--rex-wait-ms requires an integer >= 0".to_string())?;
                rex_wait_ms = raw
                    .parse::<u64>()
                    .map_err(|_| "--rex-wait-ms requires an integer >= 0".to_string())?;
            }
            "--ask-orphan-grace-ms" => {
                let raw = iter.next().ok_or_else(|| {
                    "--ask-orphan-grace-ms requires a positive integer".to_string()
                })?;
                let ms = raw.parse::<u64>().ok().filter(|v| *v > 0).ok_or_else(|| {
                    "--ask-orphan-grace-ms requires a positive integer".to_string()
                })?;
                config.ask_orphan_grace = Duration::from_millis(ms);
            }
            "--archive-grace-ms" => {
                let raw = iter
                    .next()
                    .ok_or_else(|| "--archive-grace-ms requires a positive integer".to_string())?;
                let ms =
                    raw.parse::<u64>().ok().filter(|v| *v > 0).ok_or_else(|| {
                        "--archive-grace-ms requires a positive integer".to_string()
                    })?;
                config.archive_grace = Duration::from_millis(ms);
            }
            "--migrate-only" => migrate_only = true,
            "--version" | "-V" => return Ok(ParsedAction::Version),
            "--help" | "-h" => return Ok(ParsedAction::Help),
            other => return Err(format!("unknown flag `{other}`")),
        }
    }

    Ok(ParsedAction::Run {
        config,
        migrate_only,
        rex_wait_ms,
    })
}

fn wait_for_rex_socket(
    rex_socket: &Path,
    wait_ms: u64,
    shutdown: &AtomicBool,
) -> Result<(), String> {
    if wait_ms == 0 || rex_socket.exists() {
        return Ok(());
    }
    eprintln!(
        "crestd: waiting up to {wait_ms}ms for Rex socket at {}",
        rex_socket.display()
    );
    let deadline = Instant::now() + Duration::from_millis(wait_ms);
    while !rex_socket.exists() {
        if shutdown.load(Ordering::Relaxed) {
            return Err("interrupted while waiting for Rex socket".into());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out after {wait_ms}ms waiting for Rex socket at {}",
                rex_socket.display()
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

fn main() -> ExitCode {
    let paths = CrestPaths::from_env();
    let parsed = match parse_cli(env::args().skip(1), paths) {
        Ok(p) => p,
        Err(msg) => {
            eprintln!("{msg}");
            return ExitCode::from(2);
        }
    };

    let (config, migrate_only, rex_wait_ms) = match parsed {
        ParsedAction::Version => {
            println!("crestd {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        ParsedAction::Help => {
            println!(
                "crestd [--socket PATH] [--db PATH] [--rex-socket PATH] [--tick-ms MS] [--observe-ms MS] [--rex-wait-ms MS] [--ask-orphan-grace-ms MS] [--archive-grace-ms MS] [--migrate-only]"
            );
            return ExitCode::SUCCESS;
        }
        ParsedAction::Run {
            config,
            migrate_only,
            rex_wait_ms,
        } => (config, migrate_only, rex_wait_ms),
    };

    if migrate_only {
        return match Store::open(&config.db_path) {
            Ok(_) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("crestd migration error: {err}");
                ExitCode::FAILURE
            }
        };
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

    if let Err(err) = wait_for_rex_socket(&config.rex_socket_path, rex_wait_ms, &shutdown) {
        eprintln!("crestd error: {err}");
        return ExitCode::FAILURE;
    }

    match daemon::run(&config, &shutdown) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("crestd error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_paths() -> CrestPaths {
        CrestPaths {
            socket_path: PathBuf::from("/tmp/crest.sock"),
            db_path: PathBuf::from("/tmp/crest.sqlite3"),
            receipt_path: PathBuf::from("/tmp/last-response.ndjson"),
            rex_socket_path: PathBuf::from("/tmp/rex.sock"),
        }
    }

    #[test]
    fn parses_migrate_only_and_rex_wait_ms() {
        let parsed = parse_cli(
            [
                "--db".into(),
                "/tmp/a.db".into(),
                "--rex-wait-ms".into(),
                "1500".into(),
                "--migrate-only".into(),
            ],
            test_paths(),
        )
        .expect("parse");

        match parsed {
            ParsedAction::Run {
                config,
                migrate_only,
                rex_wait_ms,
            } => {
                assert_eq!(config.db_path, PathBuf::from("/tmp/a.db"));
                assert!(migrate_only);
                assert_eq!(rex_wait_ms, 1500);
            }
            other => panic!("unexpected parsed action: {other:?}"),
        }

        assert!(parse_cli(["--rex-wait-ms".into(), "-1".into()], test_paths()).is_err());
    }
}

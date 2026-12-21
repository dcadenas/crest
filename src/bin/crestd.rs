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
        config: Box<DaemonConfig>,
        migrate_only: bool,
        rex_wait_ms: u64,
    },
}

#[allow(clippy::too_many_lines)]
fn parse_cli(
    args: impl IntoIterator<Item = String>,
    paths: CrestPaths,
) -> Result<ParsedAction, String> {
    let mut config =
        DaemonConfig::with_defaults(paths.socket_path, paths.db_path, paths.rex_socket_path);
    config.host_label = match env::var("CREST_HOST_LABEL") {
        Ok(raw) if !raw.trim().is_empty() => {
            let trimmed = raw.trim().to_string();
            if !crest::name::valid_crest_name(&trimmed) {
                return Err(format!(
                    "invalid CREST_HOST_LABEL `{trimmed}`: must match ^[a-z][a-z0-9_-]{{0,31}}$"
                ));
            }
            Some(trimmed)
        }
        _ => None,
    };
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
            "--host-label" => {
                let raw = iter
                    .next()
                    .ok_or_else(|| "--host-label requires a label".to_string())?;
                if !crest::name::valid_crest_name(&raw) {
                    return Err(format!(
                        "invalid host label `{raw}`: must match ^[a-z][a-z0-9_-]{{0,31}}$"
                    ));
                }
                config.host_label = Some(raw);
            }
            "--auto-adopt-session" => {
                let sid = parse_session_id(&mut iter, "--auto-adopt-session")?;
                if !config.auto_adopt_sessions.contains(&sid) {
                    config.auto_adopt_sessions.push(sid);
                }
            }
            "--exclude-auto-adopt-session" => {
                let sid = parse_session_id(&mut iter, "--exclude-auto-adopt-session")?;
                if !config.auto_adopt_excluded_sessions.contains(&sid) {
                    config.auto_adopt_excluded_sessions.push(sid);
                }
            }
            "--tick-ms" => {
                config.tick_interval = parse_ms_flag(&mut iter, "--tick-ms", false)?;
            }
            "--observe-ms" => {
                config.observe_timeout = parse_ms_flag(&mut iter, "--observe-ms", true)?;
            }
            "--rex-wait-ms" => {
                rex_wait_ms =
                    u64::try_from(parse_ms_flag(&mut iter, "--rex-wait-ms", true)?.as_millis())
                        .unwrap_or(u64::MAX);
            }
            "--ask-orphan-grace-ms" => {
                config.ask_orphan_grace = parse_ms_flag(&mut iter, "--ask-orphan-grace-ms", false)?;
            }
            "--archive-grace-ms" => {
                config.archive_grace = parse_ms_flag(&mut iter, "--archive-grace-ms", false)?;
            }
            "--clear-settle-ms" => {
                config.clear_settle = parse_ms_flag(&mut iter, "--clear-settle-ms", true)?;
            }
            "--renew-silence-ms" => {
                config.renew_silence = parse_ms_flag(&mut iter, "--renew-silence-ms", false)?;
            }
            "--renew-abandon-ms" => {
                config.renew_abandon = parse_ms_flag(&mut iter, "--renew-abandon-ms", false)?;
            }
            "--waiter-grace-ms" => {
                config.waiter_grace = parse_ms_flag(&mut iter, "--waiter-grace-ms", false)?;
            }
            "--migrate-only" => migrate_only = true,
            "--version" | "-V" => return Ok(ParsedAction::Version),
            "--help" | "-h" => return Ok(ParsedAction::Help),
            other => return Err(format!("unknown flag `{other}`")),
        }
    }

    if let Some(overlap) = config
        .auto_adopt_sessions
        .iter()
        .find(|sid| config.auto_adopt_excluded_sessions.contains(sid))
    {
        return Err(format!(
            "session `{overlap}` cannot be both included via --auto-adopt-session and excluded via --exclude-auto-adopt-session"
        ));
    }

    Ok(ParsedAction::Run {
        config: Box::new(config),
        migrate_only,
        rex_wait_ms,
    })
}

fn parse_session_id(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    iter.next()
        .filter(|s| {
            s.strip_prefix("session:")
                .is_some_and(|id| !id.is_empty() && !id.contains(char::is_whitespace))
        })
        .ok_or_else(|| format!("{flag} needs an exact session:ID from rex ls"))
}

fn parse_ms_flag(
    iter: &mut impl Iterator<Item = String>,
    flag: &str,
    allow_zero: bool,
) -> Result<Duration, String> {
    let requirement = if allow_zero {
        "an integer >= 0"
    } else {
        "a positive integer"
    };
    let raw = iter
        .next()
        .ok_or_else(|| format!("{flag} requires {requirement}"))?;
    let ms = raw
        .parse::<u64>()
        .ok()
        .filter(|v| allow_zero || *v > 0)
        .ok_or_else(|| format!("{flag} requires {requirement}"))?;
    Ok(Duration::from_millis(ms))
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
                "crestd [--socket PATH] [--db PATH] [--rex-socket PATH] [--host-label LABEL] [--auto-adopt-session SID] [--exclude-auto-adopt-session SID] [--tick-ms MS] [--observe-ms MS] [--rex-wait-ms MS] [--ask-orphan-grace-ms MS] [--archive-grace-ms MS] [--clear-settle-ms MS] [--renew-silence-ms MS] [--renew-abandon-ms MS] [--waiter-grace-ms MS] [--migrate-only]\n\n\
                 Live operations require Rex control API {}. Check with rex api call server.version.\n\
                 Known coding harnesses (agy, claude, codex, opencode, pi, grok) register automatically by default.\n\
                 --auto-adopt-session SID          Also register new, custom-labelled arbitrary agents in a dedicated Rex session.\n\
                 --exclude-auto-adopt-session SID  Exclude an exact session:ID from automatic known-agent registration.\n\
                 Pass an exact session:ID from rex ls. Repeat session flags as needed.",
                crest::rex::REX_API_REVISION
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
        let _guard = match daemon::claim_path(&config.db_path) {
            Ok(guard) => guard,
            Err(err) => {
                eprintln!("crestd migration error: {err}");
                return ExitCode::FAILURE;
            }
        };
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
    fn auto_adoption_is_opt_in_by_exact_session_id() {
        let flag = "--auto-adopt-session";
        let parse = |args: &[&str]| parse_cli(args.iter().map(|s| (*s).to_string()), test_paths());
        for input in [
            &[flag][..],
            &[flag, "work"],
            &[flag, "*"],
            &[flag, "session:"],
            &[flag, "session:x y"],
        ] {
            assert!(parse(input).is_err());
        }
        let ParsedAction::Run { config, .. } = parse(&[]).unwrap() else {
            panic!()
        };
        assert_eq!(config.auto_adopt_sessions.len(), 0);
        let ParsedAction::Run { config, .. } =
            parse(&[flag, "session:a", flag, "session:b", flag, "session:a"]).unwrap()
        else {
            panic!()
        };
        assert_eq!(config.auto_adopt_sessions, ["session:a", "session:b"]);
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

    #[test]
    fn parses_known_agent_auto_adopt_and_exclusion_flags() {
        let parse = |args: &[&str]| parse_cli(args.iter().map(|s| (*s).to_string()), test_paths());
        assert!(parse(&["--exclude-auto-adopt-session", "bad"]).is_err());
        assert!(
            parse(&[
                "--auto-adopt-session",
                "session:s1",
                "--exclude-auto-adopt-session",
                "session:s1",
            ])
            .is_err()
        );

        let ParsedAction::Run { config, .. } = parse(&[
            "--exclude-auto-adopt-session",
            "session:pilot",
            "--exclude-auto-adopt-session",
            "session:pilot",
        ])
        .expect("parse") else {
            panic!("expected Run");
        };
        assert_eq!(config.auto_adopt_excluded_sessions, ["session:pilot"]);
    }
}

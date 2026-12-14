//! XDG/platform path resolution and ambient Rex environment lookup.

use std::env;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Compare the working directory supplied by a caller with Rex's resolved path.
pub(crate) fn same_dir(one: &Path, two: &Path) -> bool {
    one == two
        || one
            .canonicalize()
            .is_ok_and(|v| two.canonicalize().is_ok_and(|w| w == v))
}

/// Resolved filesystem paths for `crestd`, `crest`, and Rex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrestPaths {
    /// Local daemon NDJSON Unix socket path.
    pub socket_path: PathBuf,
    /// SQLite database path.
    pub db_path: PathBuf,
    /// Client receipt persistence path (`last-response.ndjson`).
    pub receipt_path: PathBuf,
    /// Rex control Unix socket (`server.sock`).
    pub rex_socket_path: PathBuf,
}

/// Ambient Rex seat environment variables.
///
/// Rex exports `$REX_BLOCK` into every block it spawns but not `$REX_SESSION`;
/// block IDs are globally unique, so `crestd` resolves a missing session from
/// the block. Each variable is therefore read independently.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmbientRexSeat {
    /// `$REX_SESSION`, when set.
    pub session_id: Option<String>,
    /// `$REX_BLOCK`
    pub block_id: String,
}

impl CrestPaths {
    /// Resolve all paths from process environment variables and XDG defaults.
    #[must_use]
    pub fn from_env() -> Self {
        let lookup = |key: &str| env::var(key).ok().filter(|value| !value.trim().is_empty());
        Self::resolve_with(&lookup, current_uid(), cfg!(target_os = "macos"))
    }

    /// Resolve paths using an injected environment lookup (for deterministic testing).
    #[must_use]
    pub fn resolve_with<F>(get_env: &F, uid: u32, is_macos: bool) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let runtime_base = get_env("XDG_RUNTIME_DIR")
            .map_or_else(|| PathBuf::from(format!("/tmp/crest-{uid}")), PathBuf::from);
        let home = get_env("HOME").map_or_else(|| PathBuf::from("/tmp"), PathBuf::from);
        let state_base =
            get_env("XDG_STATE_HOME").map_or_else(|| home.join(".local/state"), PathBuf::from);

        let socket_path = get_env("CREST_SOCKET_PATH")
            .map_or_else(|| runtime_base.join("crest/crest.sock"), PathBuf::from);
        let db_path = get_env("CREST_DB_PATH")
            .map_or_else(|| state_base.join("crest/crest.sqlite3"), PathBuf::from);
        let receipt_path = get_env("CREST_RECEIPT_PATH").map_or_else(
            || runtime_base.join("crest/last-response.ndjson"),
            PathBuf::from,
        );
        let rex_socket_path = resolve_rex_socket(get_env, &home, &state_base, is_macos);

        Self {
            socket_path,
            db_path,
            receipt_path,
            rex_socket_path,
        }
    }
}

impl AmbientRexSeat {
    /// Read `$REX_BLOCK` (required) and `$REX_SESSION` (optional) from the current environment.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        let read = |key: &str| {
            env::var(key)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };
        Some(Self {
            session_id: read("REX_SESSION"),
            block_id: read("REX_BLOCK")?,
        })
    }
}

fn resolve_rex_socket<F>(get_env: &F, home: &Path, state_base: &Path, is_macos: bool) -> PathBuf
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(explicit) = get_env("CREST_REX_SOCKET") {
        return PathBuf::from(strip_unix_scheme(&explicit));
    }
    if let Some(rex_server) = get_env("REX_SERVER") {
        return PathBuf::from(strip_unix_scheme(&rex_server));
    }
    if is_macos {
        return home.join("Library/Application Support/rex/server.sock");
    }
    if let Some(xdg_runtime) = get_env("XDG_RUNTIME_DIR") {
        let runtime_sock = PathBuf::from(xdg_runtime).join("rex/server.sock");
        if runtime_sock.exists() || runtime_sock.parent().is_some_and(Path::exists) {
            return runtime_sock;
        }
        let state_sock = state_base.join("rex/run/server.sock");
        if state_sock.exists() {
            return state_sock;
        }
        let system_sock = PathBuf::from("/run/rex/server.sock");
        if system_sock.exists() {
            return system_sock;
        }
        return runtime_sock;
    }
    let state_sock = state_base.join("rex/run/server.sock");
    if state_sock.exists() {
        return state_sock;
    }
    let system_sock = PathBuf::from("/run/rex/server.sock");
    if system_sock.exists() {
        return system_sock;
    }
    state_sock
}

/// Strip an optional `unix://` prefix from a socket address string.
#[must_use]
pub fn strip_unix_scheme(raw: &str) -> &str {
    let trimmed = raw.trim();
    trimmed.strip_prefix("unix://").unwrap_or(trimmed)
}

fn current_uid() -> u32 {
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn resolves_explicit_overrides_and_unix_scheme() {
        let mut map = HashMap::new();
        map.insert("HOME", "/home/alice");
        map.insert("XDG_RUNTIME_DIR", "/run/user/1000");
        map.insert("XDG_STATE_HOME", "/home/alice/.state");
        map.insert("REX_SERVER", "unix:///tmp/custom-rex/server.sock");

        let paths = CrestPaths::resolve_with(&|k| map.get(k).map(ToString::to_string), 1000, false);
        assert_eq!(
            paths.socket_path,
            PathBuf::from("/run/user/1000/crest/crest.sock")
        );
        assert_eq!(
            paths.db_path,
            PathBuf::from("/home/alice/.state/crest/crest.sqlite3")
        );
        assert_eq!(
            paths.receipt_path,
            PathBuf::from("/run/user/1000/crest/last-response.ndjson")
        );
        assert_eq!(
            paths.rex_socket_path,
            PathBuf::from("/tmp/custom-rex/server.sock")
        );

        map.insert("CREST_REX_SOCKET", "/tmp/override.sock");
        let override_paths =
            CrestPaths::resolve_with(&|k| map.get(k).map(ToString::to_string), 1000, false);
        assert_eq!(
            override_paths.rex_socket_path,
            PathBuf::from("/tmp/override.sock")
        );
    }

    #[test]
    fn macos_default_uses_application_support() {
        let mut map = HashMap::new();
        map.insert("HOME", "/Users/alice");
        let paths = CrestPaths::resolve_with(&|k| map.get(k).map(ToString::to_string), 501, true);
        assert_eq!(
            paths.rex_socket_path,
            PathBuf::from("/Users/alice/Library/Application Support/rex/server.sock")
        );
    }
}

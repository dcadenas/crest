//! Pre-launch workspace-trust preparation for interactive coding backends.
//!
//! Backends such as Claude Code, Antigravity, Codex, and Pi can pause on a
//! workspace-trust dialog in a newly created folder before accepting prompts.
//! Crest prepares that trust without bypassing tool-execution permissions so
//! automated starts do not stall waiting on a human keystroke.

use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

const LOCK_RETRY_ATTEMPTS: usize = 80;
const LOCK_RETRY_DELAY: Duration = Duration::from_millis(25);
const STALE_LOCK_AGE: Duration = Duration::from_secs(15);

/// Compute the backend launch arguments passed to Rex `com.superlogical.terminal.shell`.
///
/// The returned vector injects per-launch workspace-trust flags for backends
/// that support them (`agy`, `codex`, `pi`) without turning on tool-permission
/// bypasses. Stored `incarnations.backend_args_json` attribution remains untouched.
#[must_use]
pub fn effective_launch_args(
    backend_kind: &str,
    working_directory: &str,
    backend_args: &[String],
) -> Vec<String> {
    let trimmed = trim_path_str(working_directory);
    if trimmed.is_empty() {
        return backend_args.to_vec();
    }
    let variants = cwd_variants(trimmed);
    match backend_kind {
        "agy" => agy_launch_args(&variants, backend_args),
        "codex" => codex_launch_args(&variants, trimmed, backend_args),
        "pi" => pi_launch_args(backend_args),
        _ => backend_args.to_vec(),
    }
}

/// Pre-authorize workspace trust for backends that read a user trust file.
///
/// Currently handles `"claude"` by recording `hasTrustDialogAccepted: true`
/// under `projects[<path>]` in `$CLAUDE_CONFIG_DIR/.claude.json` (or
/// `~/.claude.json`), using a cooperative lockfile and atomic rename. Other
/// backends either accept per-launch flags via [`effective_launch_args`] or
/// have no workspace-trust dialog.
///
/// Returns `Ok(true)` when the trust file was updated, `Ok(false)` when no
/// update was needed or applicable.
///
/// # Errors
///
/// Returns an `io::Error` if the existing config file is unreadable, invalid
/// JSON, or structurally unexpected (`InvalidData`), or if lock acquisition or
/// atomic replacement fails (`PermissionDenied`, `ReadOnlyFilesystem`, `TimedOut`).
pub fn prepare_workspace_trust(backend_kind: &str, working_directory: &str) -> io::Result<bool> {
    if backend_kind != "claude" {
        return Ok(false);
    }
    let Some((config_path, home_dir)) = resolve_claude_paths() else {
        return Ok(false);
    };
    prepare_claude_trust_in(
        &config_path,
        home_dir.as_deref(),
        Path::new(working_directory),
    )
}

/// Record Claude Code workspace trust for `working_directory` in `config_path`.
///
/// Excludes `/` and `home_dir` (plus its canonical path) because Claude Code
/// treats home trust as session-only. Refuses to overwrite corrupt JSON.
///
/// # Errors
///
/// Returns `InvalidData` if `config_path` exists with invalid JSON or non-object
/// `root` / `projects` / project-entry structure, or I/O errors from locking,
/// reading, or atomically replacing `config_path`.
pub fn prepare_claude_trust_in(
    config_path: &Path,
    home_dir: Option<&Path>,
    working_directory: &Path,
) -> io::Result<bool> {
    let keys = claude_trust_keys(working_directory, home_dir);
    if keys.is_empty() {
        return Ok(false);
    }

    if let Ok(bytes) = fs::read(config_path)
        && let Ok(Value::Object(root)) = serde_json::from_slice::<Value>(&bytes)
        && all_claude_keys_trusted(&root, &keys)
    {
        return Ok(false);
    }

    if let Some(parent) = config_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let _lock = DirLock::acquire(&lock_dir_path(config_path))?;
    let (mut root, existing_perms) = read_claude_config_for_update(config_path)?;
    if all_claude_keys_trusted(&root, &keys) {
        return Ok(false);
    }
    set_claude_projects_trusted(&mut root, &keys, config_path)?;

    let mut encoded = serde_json::to_vec_pretty(&Value::Object(root))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    encoded.push(b'\n');
    atomic_write_config(config_path, &encoded, existing_perms)?;
    Ok(true)
}

fn agy_launch_args(variants: &[String], backend_args: &[String]) -> Vec<String> {
    let mut args = backend_args.to_vec();
    let mut idx = 0;
    while idx < args.len() {
        if args[idx] == "--settings" {
            if let Some(raw) = args.get(idx + 1)
                && let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(raw)
            {
                merge_trusted_workspaces(&mut map, variants);
                args[idx + 1] = Value::Object(map).to_string();
            }
            return args;
        }
        if let Some(raw) = args[idx].strip_prefix("--settings=") {
            if let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(raw) {
                merge_trusted_workspaces(&mut map, variants);
                args[idx] = format!("--settings={}", Value::Object(map));
            }
            return args;
        }
        idx += 1;
    }
    args.push("--settings".into());
    args.push(json!({"trustedWorkspaces": variants}).to_string());
    args
}

fn merge_trusted_workspaces(map: &mut Map<String, Value>, variants: &[String]) {
    match map.get_mut("trustedWorkspaces") {
        Some(Value::Array(entries)) => {
            for path in variants {
                if !entries.iter().any(|item| item.as_str() == Some(path)) {
                    entries.push(Value::String(path.clone()));
                }
            }
        }
        Some(_) => {}
        None => {
            let entries = variants.iter().cloned().map(Value::String).collect();
            map.insert("trustedWorkspaces".into(), Value::Array(entries));
        }
    }
}

fn codex_launch_args(variants: &[String], trimmed: &str, backend_args: &[String]) -> Vec<String> {
    let home_dir = env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    // Current Codex splits dotted -c keys even inside quoted paths. One
    // inline TOML table preserves literal path components. Respect an
    // operator's own projects override, including an explicit refusal.
    if backend_args.iter().any(|arg| {
        let key = arg.strip_prefix("--config=").unwrap_or(arg).trim_start();
        key.starts_with("projects.") || key.starts_with("projects=") || key.starts_with("projects ")
    }) {
        return backend_args.to_vec();
    }
    let mut candidates = variants.to_vec();
    if let Some(git_root) = find_git_root(Path::new(trimmed)) {
        let main = linked_main_checkout(Path::new(&git_root));
        candidates.extend(cwd_variants(&git_root));
        if let Some(root) = main.as_deref().and_then(Path::to_str) {
            candidates.extend(cwd_variants(root));
        }
    }
    candidates.sort();
    candidates.dedup();
    let entries: Vec<_> = candidates
        .into_iter()
        .filter(|path| path != "/" && !is_home_variant(path, home_dir.as_deref()))
        .map(|path| format!("{}={{trust_level=\"trusted\"}}", quote_toml_key(&path)))
        .collect();
    if entries.is_empty() {
        return backend_args.to_vec();
    }
    let mut result = vec!["-c".into(), format!("projects={{{}}}", entries.join(","))];
    result.extend_from_slice(backend_args);
    result
}

/// Codex resolves a linked checkout to the main repository. A gitdir
/// string in a checkout alone must never extend trust to another path.
pub(crate) fn linked_main_checkout(root: &Path) -> Option<PathBuf> {
    fn pointer(path: &Path, prefix: &str) -> Option<PathBuf> {
        let stat = fs::symlink_metadata(path).ok()?;
        if !stat.is_file() || stat.len() > 8192 {
            return None;
        }
        let text = fs::read_to_string(path).ok()?;
        let relative = text.trim_end().strip_prefix(prefix)?;
        path.parent()?.join(relative).canonicalize().ok()
    }
    let link = root.join(".git");
    let metadata = pointer(&link, "gitdir: ")?;
    let worktrees = metadata.parent()?;
    let common = worktrees.parent()?;
    if worktrees.file_name()? != "worktrees"
        || common.file_name()? != ".git"
        || pointer(&metadata.join("commondir"), "")? != common
        || pointer(&metadata.join("gitdir"), "")? != link
    {
        return None;
    }
    Some(common.parent()?.to_path_buf())
}

fn pi_launch_args(backend_args: &[String]) -> Vec<String> {
    let already_specified = backend_args
        .iter()
        .any(|arg| matches!(arg.as_str(), "-a" | "--approve" | "-na" | "--no-approve"));
    if already_specified {
        return backend_args.to_vec();
    }
    let mut result = Vec::with_capacity(backend_args.len() + 1);
    result.push("--approve".into());
    result.extend_from_slice(backend_args);
    result
}

fn quote_toml_key(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| {
        let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    })
}

fn trim_path_str(path: &str) -> &str {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() && path.starts_with('/') {
        "/"
    } else {
        trimmed
    }
}

fn cwd_variants(trimmed: &str) -> Vec<String> {
    let mut variants = vec![trimmed.to_string()];
    if let Ok(canonical) = fs::canonicalize(trimmed)
        && let Some(canon_str) = canonical.to_str()
    {
        let canon_trimmed = trim_path_str(canon_str).to_string();
        if !canon_trimmed.is_empty() && !variants.contains(&canon_trimmed) {
            variants.push(canon_trimmed);
        }
    }
    variants
}

fn find_git_root(start: &Path) -> Option<String> {
    let resolved = fs::canonicalize(start).unwrap_or_else(|_| start.to_path_buf());
    for ancestor in resolved.ancestors() {
        if ancestor.join(".git").exists()
            && let Some(path) = ancestor.to_str()
        {
            return Some(trim_path_str(path).to_string());
        }
    }
    None
}

fn is_home_variant(candidate: &str, home_dir: Option<&Path>) -> bool {
    let Some(home) = home_dir else {
        return false;
    };
    if home
        .to_str()
        .is_some_and(|raw| trim_path_str(raw) == candidate)
    {
        return true;
    }
    fs::canonicalize(home)
        .ok()
        .and_then(|canon| canon.to_str().map(|raw| trim_path_str(raw) == candidate))
        .unwrap_or(false)
}

fn claude_trust_keys(working_directory: &Path, home_dir: Option<&Path>) -> Vec<String> {
    if !working_directory.is_absolute() || !working_directory.is_dir() {
        return Vec::new();
    }
    let Some(raw_cwd) = working_directory.to_str() else {
        return Vec::new();
    };
    let trimmed = trim_path_str(raw_cwd);
    if trimmed.is_empty() {
        return Vec::new();
    }

    let mut candidates = cwd_variants(trimmed);
    if let Some(git_root) = find_git_root(Path::new(trimmed)) {
        for variant in cwd_variants(&git_root) {
            if !candidates.contains(&variant) {
                candidates.push(variant);
            }
        }
    }
    candidates.retain(|key| key != "/" && !is_home_variant(key, home_dir));
    candidates
}

fn resolve_claude_paths() -> Option<(PathBuf, Option<PathBuf>)> {
    let home = env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    if let Some(config_dir) = env::var_os("CLAUDE_CONFIG_DIR").filter(|value| !value.is_empty()) {
        return Some((PathBuf::from(config_dir).join(".claude.json"), home));
    }
    home.map(|dir| (dir.join(".claude.json"), Some(dir)))
}

fn all_claude_keys_trusted(root: &Map<String, Value>, keys: &[String]) -> bool {
    let Some(Value::Object(projects)) = root.get("projects") else {
        return false;
    };
    keys.iter().all(|key| {
        projects
            .get(key)
            .and_then(Value::as_object)
            .and_then(|entry| entry.get("hasTrustDialogAccepted"))
            == Some(&Value::Bool(true))
    })
}

fn read_claude_config_for_update(
    config_path: &Path,
) -> io::Result<(Map<String, Value>, Option<fs::Permissions>)> {
    let bytes = match fs::read(config_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok((Map::new(), None));
        }
        Err(error) => return Err(error),
    };
    let perms = fs::metadata(config_path)?.permissions();
    let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} is not valid JSON; refusing to overwrite",
                config_path.display()
            ),
        )
    })?;
    let Value::Object(root) = parsed else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} root must be a JSON object; refusing to overwrite",
                config_path.display()
            ),
        ));
    };
    Ok((root, Some(perms)))
}

fn set_claude_projects_trusted(
    root: &mut Map<String, Value>,
    keys: &[String],
    config_path: &Path,
) -> io::Result<()> {
    if !root.contains_key("projects") {
        root.insert("projects".into(), Value::Object(Map::new()));
    }
    let Some(Value::Object(projects)) = root.get_mut("projects") else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} projects field is not a JSON object; refusing to overwrite",
                config_path.display()
            ),
        ));
    };
    for key in keys {
        match projects.get_mut(key) {
            Some(Value::Object(entry)) => {
                entry.insert("hasTrustDialogAccepted".into(), Value::Bool(true));
            }
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{} projects[{key}] is not a JSON object; refusing to overwrite",
                        config_path.display()
                    ),
                ));
            }
            None => {
                projects.insert(key.clone(), default_claude_project_entry());
            }
        }
    }
    Ok(())
}

fn default_claude_project_entry() -> Value {
    json!({
        "allowedTools": [],
        "mcpContextUris": [],
        "mcpServers": {},
        "enabledMcpjsonServers": [],
        "disabledMcpjsonServers": [],
        "hasTrustDialogAccepted": true,
        "hasClaudeMdExternalIncludesApproved": false,
        "hasClaudeMdExternalIncludesWarningShown": false
    })
}

fn lock_dir_path(config_path: &Path) -> PathBuf {
    let mut os = config_path.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

struct DirLock {
    path: PathBuf,
}

impl DirLock {
    fn acquire(path: &Path) -> io::Result<Self> {
        let mut broke_stale = false;
        for attempt in 0..LOCK_RETRY_ATTEMPTS {
            match fs::create_dir(path) {
                Ok(()) => {
                    return Ok(Self {
                        path: path.to_path_buf(),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    if !broke_stale && is_stale_lock(path, STALE_LOCK_AGE) {
                        let _ = fs::remove_dir(path);
                        broke_stale = true;
                        continue;
                    }
                    if attempt + 1 == LOCK_RETRY_ATTEMPTS {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            format!(
                                "timed out waiting for workspace trust lock {}",
                                path.display()
                            ),
                        ));
                    }
                    thread::sleep(LOCK_RETRY_DELAY);
                }
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "timed out waiting for workspace trust lock {}",
                path.display()
            ),
        ))
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.path);
    }
}

fn is_stale_lock(path: &Path, max_age: Duration) -> bool {
    fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age > max_age)
}

fn atomic_write_config(
    config_path: &Path,
    bytes: &[u8],
    existing_perms: Option<fs::Permissions>,
) -> io::Result<()> {
    let parent = config_path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = config_path
        .file_name()
        .and_then(|part| part.to_str())
        .unwrap_or(".claude.json");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let tmp_path = parent.join(format!("{name}.tmp.{}.{nanos}", std::process::id()));

    let result = (|| -> io::Result<()> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(&tmp_path)?;
        file.write_all(bytes)?;
        if let Some(perms) = existing_perms {
            file.set_permissions(perms)?;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, config_path)?;
        Ok(())
    })();

    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepares_claude_trust_for_fresh_dir_and_is_idempotent() {
        let root = tempfile::tempdir().expect("tempdir");
        let home = root.path().join("home");
        let project = root.path().join("task-dream");
        fs::create_dir_all(&home).expect("home");
        fs::create_dir_all(&project).expect("project");
        let config_path = home.join(".claude.json");
        fs::write(
            &config_path,
            serde_json::to_vec_pretty(&json!({
                "oauthAccount": {"email": "kept@example.com"},
                "projects": {
                    "/existing": {
                        "hasTrustDialogAccepted": false,
                        "allowedTools": ["Read"]
                    }
                }
            }))
            .expect("json"),
        )
        .expect("write initial config");

        let updated = prepare_claude_trust_in(&config_path, Some(&home), &project)
            .expect("first prepare succeeds");
        assert!(updated);

        let parsed: Value =
            serde_json::from_slice(&fs::read(&config_path).expect("read")).expect("valid json");
        let key = project.to_string_lossy().into_owned();
        assert_eq!(parsed["oauthAccount"]["email"], "kept@example.com");
        assert_eq!(parsed["projects"]["/existing"]["allowedTools"][0], "Read");
        assert_eq!(
            parsed["projects"][&key]["hasTrustDialogAccepted"],
            Value::Bool(true)
        );
        assert_eq!(
            parsed["projects"][&key]["hasClaudeMdExternalIncludesApproved"],
            Value::Bool(false)
        );

        let second = prepare_claude_trust_in(&config_path, Some(&home), &project)
            .expect("second prepare succeeds");
        assert!(!second, "already trusted path should not rewrite config");
    }

    #[test]
    fn prepares_claude_trust_for_git_worktree_and_never_trusts_home() {
        let root = tempfile::tempdir().expect("tempdir");
        let home = root.path().join("home");
        let repo = root.path().join("worktree");
        let subdir = repo.join("crates/app");
        fs::create_dir_all(&home).expect("home");
        fs::create_dir_all(&subdir).expect("subdir");
        fs::write(repo.join(".git"), "gitdir: /somewhere/else\n").expect(".git file");

        let config_path = home.join(".claude.json");
        let updated =
            prepare_claude_trust_in(&config_path, Some(&home), &subdir).expect("prepare subdir");
        assert!(updated);

        let parsed: Value =
            serde_json::from_slice(&fs::read(&config_path).expect("read")).expect("valid json");
        let subdir_key = subdir.to_string_lossy().into_owned();
        let repo_key = repo.canonicalize().unwrap().to_string_lossy().into_owned();
        assert_eq!(
            parsed["projects"][&subdir_key]["hasTrustDialogAccepted"],
            Value::Bool(true)
        );
        assert_eq!(
            parsed["projects"][&repo_key]["hasTrustDialogAccepted"],
            Value::Bool(true)
        );

        let home_updated = prepare_claude_trust_in(&config_path, Some(&home), &home)
            .expect("home path skips without error");
        assert!(!home_updated);
        let after_home: Value =
            serde_json::from_slice(&fs::read(&config_path).expect("read")).expect("valid json");
        assert!(
            after_home["projects"]
                .get(home.to_string_lossy().as_ref())
                .is_none()
        );
    }

    #[test]
    fn refuses_to_overwrite_corrupt_claude_config() {
        let root = tempfile::tempdir().expect("tempdir");
        let project = root.path().join("project");
        fs::create_dir_all(&project).expect("project");
        let config_path = root.path().join(".claude.json");
        fs::write(&config_path, b"{not valid json").expect("write corrupt");

        let error = prepare_claude_trust_in(&config_path, None, &project)
            .expect_err("corrupt JSON must fail closed");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            fs::read(&config_path).expect("read back"),
            b"{not valid json"
        );
    }

    #[test]
    fn agy_launch_args_injects_or_merges_inline_settings_only() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join("work");
        fs::create_dir_all(&dir).expect("dir");
        let cwd = dir.to_string_lossy().into_owned();

        let added = effective_launch_args("agy", &cwd, &["--mode".into(), "auto".into()]);
        assert_eq!(added[0], "--mode");
        assert_eq!(added[1], "auto");
        assert_eq!(added[2], "--settings");
        let parsed: Value = serde_json::from_str(&added[3]).expect("json");
        assert!(
            parsed["trustedWorkspaces"]
                .as_array()
                .expect("array")
                .iter()
                .any(|item| item.as_str() == Some(cwd.as_str()))
        );

        let merged = effective_launch_args(
            "agy",
            &cwd,
            &[
                "--settings".into(),
                r#"{"model":"Carbon","trustedWorkspaces":["/other"]}"#.into(),
            ],
        );
        assert_eq!(merged.len(), 2);
        let parsed: Value = serde_json::from_str(&merged[1]).expect("json");
        assert_eq!(parsed["model"], "Carbon");
        assert_eq!(parsed["trustedWorkspaces"][0], "/other");
        assert_eq!(parsed["trustedWorkspaces"][1], cwd);

        let merged_eq =
            effective_launch_args("agy", &cwd, &[r#"--settings={"model":"Carbon"}"#.into()]);
        assert_eq!(merged_eq.len(), 1);
        let raw = merged_eq[0].strip_prefix("--settings=").expect("prefix");
        let parsed: Value = serde_json::from_str(raw).expect("json");
        assert_eq!(parsed["model"], "Carbon");
        assert_eq!(parsed["trustedWorkspaces"][0], cwd);

        let file_arg = effective_launch_args(
            "agy",
            &cwd,
            &["--settings".into(), "/tmp/settings.json".into()],
        );
        assert_eq!(file_arg, vec!["--settings", "/tmp/settings.json"]);
    }

    #[test]
    fn codex_trust_handles_dot_paths_and_checks_both_ends_of_linked_worktrees() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let main = base.join("project.name");
        let checkout = base.join("linked.worktree");
        let nested = checkout.join("sub");
        let meta = main.join(".git/worktrees/review");
        fs::create_dir_all(&meta).unwrap();
        fs::create_dir_all(&nested).unwrap();
        fs::write(
            checkout.join(".git"),
            format!("gitdir: {}\n", meta.display()),
        )
        .unwrap();
        fs::write(meta.join("commondir"), "../..\n").unwrap();
        let args = || effective_launch_args("codex", nested.to_str().unwrap(), &[]);
        let wrong = args();
        assert!(wrong[1].starts_with("projects={"));
        assert!(!wrong[1].contains("project.name"));
        fs::write(
            meta.join("gitdir"),
            format!("{}/.git\n", checkout.display()),
        )
        .unwrap();
        let valid = args();
        assert!(valid[1].contains(&format!(
            r#""{}"={{trust_level="trusted"}}"#,
            main.display()
        )));
        assert!(valid[1].contains("linked.worktree"));
        assert_eq!(valid.len(), 2);
        assert_eq!(
            effective_launch_args("codex", nested.to_str().unwrap(), &valid),
            valid
        );
        fs::write(meta.join("gitdir"), "/somewhere/else/.git\n").unwrap();
        assert!(!args()[1].contains("project.name"));
        let custom = ["-c".to_owned(), "projects={}".to_owned()];
        assert_eq!(
            effective_launch_args("codex", nested.to_str().unwrap(), &custom),
            custom
        );
    }

    #[test]
    fn codex_pi_claude_and_opencode_launch_args_match_backend_contracts() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().canonicalize().unwrap().join("repo");
        fs::create_dir_all(&dir).expect("dir");
        let cwd = dir.to_string_lossy().into_owned();

        let codex = effective_launch_args("codex", &cwd, &["--model".into(), "gpt-5".into()]);
        assert_eq!(codex[0], "-c");
        assert_eq!(
            codex[1],
            format!("projects={{\"{cwd}\"={{trust_level=\"trusted\"}}}}")
        );
        assert_eq!(&codex[2..], &["--model", "gpt-5"]);

        let codex_existing = effective_launch_args("codex", &cwd, &codex[..2]);
        assert_eq!(codex_existing.len(), 2);

        let pi = effective_launch_args("pi", &cwd, &["--model".into(), "sonnet".into()]);
        assert_eq!(pi, vec!["--approve", "--model", "sonnet"]);

        let pi_no_approve = effective_launch_args("pi", &cwd, &["--no-approve".into()]);
        assert_eq!(pi_no_approve, vec!["--no-approve"]);

        let base = vec!["--model".to_string(), "opus".to_string()];
        assert_eq!(effective_launch_args("claude", &cwd, &base), base);
        assert_eq!(effective_launch_args("opencode", &cwd, &base), base);
    }
}

//! Public agent alias validation and working-directory derivation.

use std::collections::HashSet;
use std::path::Path;

use thiserror::Error;

/// Maximum length of a Crest public agent alias.
pub const CREST_NAME_MAX: usize = 32;

/// Error returned when a public alias is invalid or cannot be derived.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{0}")]
pub struct NameError(pub String);

/// Return whether `name` satisfies `^[a-z][a-z0-9_-]{0,31}$`.
#[must_use]
pub fn valid_crest_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some('a'..='z'))
        && name.len() <= CREST_NAME_MAX
        && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '_'))
}

/// Address of a Crest agent, optionally qualified by a federation host label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTarget {
    /// Peer host label, or `None` for the local host.
    pub host: Option<String>,
    /// Agent public alias on that host.
    pub name: String,
}

/// Parse a recipient written as `name`, `host:name`, or `name` plus an explicit `--host`.
///
/// # Errors
///
/// Returns [`NameError`] when either part is not a legal alias, when the name
/// has more than one `:`, or when an inline host disagrees with `explicit_host`.
pub fn parse_target_address(
    raw: &str,
    explicit_host: Option<&str>,
) -> Result<ParsedTarget, NameError> {
    let (inline_host, name) = match raw.split_once(':') {
        Some((host, name)) => (Some(host), name),
        None => (None, raw),
    };
    if name.contains(':') {
        return Err(NameError(format!(
            "invalid agent address `{raw}`: use `name` or `host:name`"
        )));
    }
    let host = match (inline_host, explicit_host) {
        (Some(inline), Some(explicit)) if inline != explicit => {
            return Err(NameError(format!(
                "ambiguous_target: `{raw}` names host `{inline}` but --host is `{explicit}`"
            )));
        }
        (Some(host), _) | (None, Some(host)) => Some(host),
        (None, None) => None,
    };
    if let Some(host) = host
        && !valid_crest_name(host)
    {
        return Err(NameError(format!("invalid host label `{host}`")));
    }
    if !valid_crest_name(name) {
        return Err(NameError(format!("invalid agent alias `{name}`")));
    }
    Ok(ParsedTarget {
        host: host.map(str::to_owned),
        name: name.to_owned(),
    })
}

/// Sanitize raw text into a Crest-legal alias, or `None` if nothing valid remains.
#[must_use]
pub fn sanitize_crest_name(raw: &str) -> Option<String> {
    let mut out = String::new();
    for ch in raw.chars() {
        let mapped = if ch.is_ascii_uppercase() {
            Some(ch.to_ascii_lowercase())
        } else if ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '_') {
            Some(ch)
        } else if ch.is_ascii_whitespace() || matches!(ch, '.' | ':' | '/') {
            Some('-')
        } else {
            None
        };
        if let Some(next) = mapped {
            if next == '-' && out.ends_with('-') {
                continue;
            }
            out.push(next);
        }
    }
    while out.starts_with(|ch: char| !ch.is_ascii_lowercase()) {
        out.remove(0);
    }
    while out.ends_with('-') || out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() {
        return None;
    }
    out.truncate(CREST_NAME_MAX);
    while out.ends_with('-') || out.ends_with('_') {
        out.pop();
    }
    (!out.is_empty() && valid_crest_name(&out)).then_some(out)
}

/// Derive a unique live alias from `working_directory` and `block_id`.
///
/// Uses the sanitized working-directory basename when unused, falling back to a
/// single `block_id` suffix on collision. Fails closed if both are taken.
///
/// # Errors
///
/// Returns [`NameError`] if no legal alias can be derived or the derived
/// candidate collides with `taken`.
pub fn aligned_live_name(
    working_directory: &str,
    block_id: &str,
    taken: impl IntoIterator<Item = impl AsRef<str>>,
) -> Result<String, NameError> {
    let taken: HashSet<String> = taken
        .into_iter()
        .map(|name| name.as_ref().to_string())
        .collect();
    let short_block = short_block_token(block_id);
    let base = basename_candidate(working_directory)
        .or_else(|| sanitize_crest_name(&short_block))
        .ok_or_else(|| NameError("cannot derive a Crest-legal public alias".into()))?;
    if !taken.contains(&base) {
        return Ok(base);
    }
    let suffix = sanitize_crest_name(&short_block).ok_or_else(|| {
        NameError("cannot derive a stable block suffix for colliding alias".into())
    })?;
    let candidate = fit_suffixed_name(&base, &suffix).ok_or_else(|| {
        NameError("colliding alias cannot fit a block suffix within 32 characters".into())
    })?;
    if taken.contains(&candidate) {
        return Err(NameError(format!(
            "derived alias `{candidate}` is already in use"
        )));
    }
    Ok(candidate)
}

/// Return whether a Rex block label is empty or a Rex auto-generated default.
#[must_use]
pub fn is_default_rex_label(label: &str) -> bool {
    let trimmed = label.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("terminal")
        || trimmed.eq_ignore_ascii_case("shell")
        || matches!(trimmed, "sh" | "bash" | "zsh" | "fish")
        || trimmed.starts_with("Block ")
}

/// Return whether a Rex window label is empty or a Rex auto-generated default (`Window <hex>`).
#[must_use]
pub fn is_default_rex_window_label(label: &str) -> bool {
    let trimmed = label.trim();
    trimmed.is_empty() || trimmed.starts_with("Window ")
}

/// Derive a human-friendly Rex window label from `cwd`: Git repository name
/// (resolving linked worktrees to the main checkout), otherwise the directory
/// name, falling back to `fallback`.
#[must_use]
pub fn rex_window_label_for_cwd(cwd: &str, fallback: &str) -> String {
    let path = Path::new(cwd);
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let repo_root = resolved.ancestors().find_map(|ancestor| {
        let dot_git = ancestor.join(".git");
        if dot_git.is_dir() {
            Some(ancestor.to_path_buf())
        } else if dot_git.is_file() {
            Some(
                crate::workspace_trust::linked_main_checkout(ancestor)
                    .unwrap_or_else(|| ancestor.to_path_buf()),
            )
        } else {
            None
        }
    });
    let raw_name = repo_root
        .as_deref()
        .and_then(Path::file_name)
        .or_else(|| path.file_name())
        .and_then(|name| name.to_str());
    if let Some(raw) = raw_name {
        let clean: String = raw
            .trim()
            .chars()
            .filter(|ch| !ch.is_control())
            .take(128)
            .collect();
        let clean = clean.trim();
        if !clean.is_empty() && !is_default_rex_window_label(clean) {
            return clean.to_string();
        }
    }
    fallback.to_string()
}

/// Format a non-alias display label for a superseded handoff predecessor block/window.
#[must_use]
pub fn superseded_rex_label(
    public_name: &str,
    incarnation_id: crate::domain::IncarnationId,
) -> String {
    format!("{public_name} (old #{incarnation_id})")
}

fn short_block_token(block_id: &str) -> String {
    let stripped = block_id.strip_prefix("block:").unwrap_or(block_id);
    let alnum: Vec<char> = stripped
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect();
    if alnum.is_empty() {
        "blk".into()
    } else {
        // Use the random tail rather than the UUIDv7 timestamp prefix so concurrent blocks collide rarely.
        let start = alnum.len().saturating_sub(8);
        let tail: String = alnum[start..].iter().collect();
        format!("b{tail}")
    }
}

fn basename_candidate(working_directory: &str) -> Option<String> {
    let name = Path::new(working_directory).file_name()?.to_str()?;
    sanitize_crest_name(name)
}

fn fit_suffixed_name(base: &str, suffix: &str) -> Option<String> {
    let needed = suffix.len().checked_add(1)?;
    if needed >= CREST_NAME_MAX {
        return sanitize_crest_name(suffix);
    }
    let keep = CREST_NAME_MAX - needed;
    if keep == 0 {
        return None;
    }
    let mut stem: String = base.chars().take(keep).collect();
    while stem.ends_with('-') || stem.ends_with('_') {
        stem.pop();
    }
    if stem.is_empty() {
        return None;
    }
    let candidate = format!("{stem}-{suffix}");
    valid_crest_name(&candidate).then_some(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alias_validation_and_sanitization() {
        assert!(valid_crest_name("coordinator"));
        assert!(valid_crest_name("agent_1-a"));
        assert!(!valid_crest_name("Reviewer"));
        assert!(!valid_crest_name("1abc"));
        assert!(!valid_crest_name(&"a".repeat(33)));

        assert_eq!(sanitize_crest_name("Crest.Repo"), Some("crest-repo".into()));
        assert_eq!(sanitize_crest_name("123-worker"), Some("worker".into()));
        assert_eq!(sanitize_crest_name("!!!"), None);
    }

    #[test]
    fn collision_appends_one_block_suffix_and_fails_on_second() {
        let block_id = "block:9499c95d-491a-425b-8755-f68e4b4bfd47";
        let first = aligned_live_name("/tmp/crest", block_id, None::<&str>).expect("free");
        assert_eq!(first, "crest");

        let second = aligned_live_name("/tmp/crest", block_id, ["crest"]).expect("suffixed");
        assert_eq!(second, "crest-b4b4bfd47");
        assert!(valid_crest_name(&second));

        let err = aligned_live_name("/tmp/crest", block_id, ["crest", "crest-b4b4bfd47"])
            .expect_err("double collision");
        assert!(err.0.contains("already in use"));
    }

    #[test]
    fn uuidv7_collision_uses_random_tail_not_timestamp_prefix() {
        let block_a = "block:01a27c65-6057-7537-a97a-a835cd173072";
        let block_b = "block:01a27c65-6542-751a-88ad-ce36d90c1aed";
        let alias_a = aligned_live_name("/tmp/demo-repo", block_a, ["demo-repo"]).expect("first");
        let alias_b =
            aligned_live_name("/tmp/demo-repo", block_b, ["demo-repo", &alias_a]).expect("second");
        assert_eq!(alias_a, "demo-repo-bcd173072");
        assert_eq!(alias_b, "demo-repo-bd90c1aed");
    }

    #[test]
    fn parses_host_qualified_targets() {
        let bare = parse_target_address("reviewer", None).expect("bare");
        assert_eq!((bare.host, bare.name.as_str()), (None, "reviewer"));
        let inline = parse_target_address("mac:reviewer", None).expect("inline");
        assert_eq!(inline.host.as_deref(), Some("mac"));
        assert_eq!(inline.name, "reviewer");
        let flag = parse_target_address("reviewer", Some("mac")).expect("flag");
        assert_eq!(flag.host.as_deref(), Some("mac"));
        let same = parse_target_address("mac:reviewer", Some("mac")).expect("same");
        assert_eq!(same.host.as_deref(), Some("mac"));
        assert!(parse_target_address("mac:reviewer", Some("linux")).is_err());
        assert!(parse_target_address("a:b:c", None).is_err());
        assert!(parse_target_address("Mac:reviewer", None).is_err());
        assert!(parse_target_address("mac:", None).is_err());
        assert!(parse_target_address(":x", None).is_err());
    }

    #[test]
    fn detects_default_rex_labels() {
        assert!(is_default_rex_label(""));
        assert!(is_default_rex_label("Terminal"));
        assert!(is_default_rex_label("shell"));
        assert!(is_default_rex_label("bash"));
        assert!(is_default_rex_label("Block 89abcdef"));
        assert!(!is_default_rex_label("reviewer"));

        assert!(is_default_rex_window_label(""));
        assert!(is_default_rex_window_label("Window 732f5fef"));
        assert!(!is_default_rex_window_label("divine-agents"));
        assert!(!is_default_rex_window_label("Window"));
    }

    #[test]
    fn derives_window_label_from_git_repo_worktree_or_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let main_repo = tmp.path().join("MyRepo");
        let nested = main_repo.join("packages").join("web");
        std::fs::create_dir_all(main_repo.join(".git").join("worktrees").join("wt1")).unwrap();
        std::fs::create_dir_all(&nested).unwrap();

        let worktree = tmp.path().join("wt1-checkout");
        std::fs::create_dir_all(&worktree).unwrap();
        let wt_meta = main_repo.join(".git").join("worktrees").join("wt1");
        let main_git = std::fs::canonicalize(main_repo.join(".git")).unwrap();
        let wt_meta_canon = std::fs::canonicalize(&wt_meta).unwrap();
        let worktree_git = std::fs::canonicalize(&worktree).unwrap().join(".git");
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_meta_canon.display()),
        )
        .unwrap();
        std::fs::write(
            wt_meta.join("commondir"),
            format!("{}\n", main_git.display()),
        )
        .unwrap();
        std::fs::write(
            wt_meta.join("gitdir"),
            format!("{}\n", worktree_git.display()),
        )
        .unwrap();

        let plain_dir = tmp.path().join("scratch-notes");
        std::fs::create_dir_all(&plain_dir).unwrap();

        assert_eq!(
            rex_window_label_for_cwd(nested.to_str().unwrap(), "web"),
            "MyRepo"
        );
        assert_eq!(
            rex_window_label_for_cwd(worktree.to_str().unwrap(), "wt1-checkout"),
            "MyRepo"
        );
        assert_eq!(
            rex_window_label_for_cwd(plain_dir.to_str().unwrap(), "scratch-notes"),
            "scratch-notes"
        );
        assert_eq!(rex_window_label_for_cwd("/", "fallback"), "fallback");
    }

    #[test]
    fn formats_unique_non_alias_superseded_rex_label() {
        let inc42 = crate::domain::IncarnationId::new(42).expect("inc 42");
        let label = superseded_rex_label("pilot-dev", inc42);
        assert_eq!(label, "pilot-dev (old #42)");
        assert!(!valid_crest_name(&label));
        assert!(!is_default_rex_label(&label));
        assert!(!is_default_rex_window_label(&label));

        let max_name = "a".repeat(CREST_NAME_MAX);
        let max_id = crate::domain::IncarnationId::new(i64::MAX).expect("max inc");
        let max_label = superseded_rex_label(&max_name, max_id);
        assert!(max_label.len() <= 128);
        assert!(!max_label.chars().any(char::is_control));

        let inc1159 = crate::domain::IncarnationId::new(1159).expect("inc 1159");
        let second = superseded_rex_label("pilot-dev", inc1159);
        assert_ne!(label, second);
    }
}

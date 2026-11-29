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

fn short_block_token(block_id: &str) -> String {
    let stripped = block_id.strip_prefix("block:").unwrap_or(block_id);
    let alnum: String = stripped
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(8)
        .collect();
    if alnum.is_empty() {
        "blk".into()
    } else {
        format!("b{alnum}")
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
        assert_eq!(second, "crest-b9499c95d");
        assert!(valid_crest_name(&second));

        let err = aligned_live_name("/tmp/crest", block_id, ["crest", "crest-b9499c95d"])
            .expect_err("double collision");
        assert!(err.0.contains("already in use"));
    }

    #[test]
    fn detects_default_rex_labels() {
        assert!(is_default_rex_label(""));
        assert!(is_default_rex_label("Terminal"));
        assert!(is_default_rex_label("shell"));
        assert!(is_default_rex_label("bash"));
        assert!(is_default_rex_label("Block 89abcdef"));
        assert!(!is_default_rex_label("reviewer"));
    }
}

//! Automatic registration for dedicated agent sessions and known interactive harnesses.
//! A native harness hook can add a thread ID, but is never required for binding.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use super::{
    AdoptParams, CallerContext, CrestService, LabelRepair, PreparedAdopt, RpcRequest, ServiceError,
    SessionReportParams, parse_params,
};
use crate::name::{
    aligned_live_name, is_default_rex_label, is_default_rex_window_label, valid_crest_name,
};
use crate::rex::{BlockObservation, REX_TERMINAL_CREATOR, RexSnapshot, is_shell_program};
use crate::store::NativeSessionRelinkLookup;
use serde_json::Value;

/// Outcome of an automatic registration scan across live Rex blocks.
#[derive(Debug, Default)]
pub(crate) struct AutoAdoptResult {
    pub pending_labels: Vec<PreparedAdopt>,
    pub window_repairs: Vec<LabelRepair>,
}

/// Daemon-wide policy controlling automatic terminal registration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AutoAdoptPolicy {
    /// Exact Rex session IDs allowing custom-labeled direct programs and known harnesses.
    pub sessions: Vec<String>,
    /// Exact Rex session IDs excluded from automatic known-agent registration.
    pub excluded_sessions: Vec<String>,
}

impl AutoAdoptPolicy {
    /// Return whether `session_id` allows direct custom-labeled non-shell programs.
    #[must_use]
    pub fn allows_direct_custom(&self, session_id: &str) -> bool {
        self.sessions.iter().any(|id| id == session_id)
    }

    /// Return whether `session_id` allows automatic registration of known agent harnesses.
    #[must_use]
    pub fn allows_known_agents(&self, session_id: &str) -> bool {
        self.allows_direct_custom(session_id)
            || !self.excluded_sessions.iter().any(|id| id == session_id)
    }
}

impl CrestService {
    /// An agent can invoke its first hook or ask for its ID before the first
    /// periodic observation. Existing bindings stay on the normal fast path.
    pub(crate) fn needs_registration_scan(
        &self,
        req: &RpcRequest,
        policy: &AutoAdoptPolicy,
    ) -> bool {
        // A registered sender can address a just-launched peer before the
        // next periodic observation. Do not refresh a known or retired name.
        let lookup = match req.method.as_str() {
            "ask" | "tell" => req.params["recipient"].as_str(),
            "who" if req.params["resolve"] == true => req.params["name"].as_str(),
            _ => None,
        };
        if let Some(name) = lookup
            && (self.store.unclaimed(name, None).unwrap_or(false)
                || self.store.name_may_auto_readopt(name).unwrap_or(false))
        {
            return true;
        }
        let target = match req.method.as_str() {
            "who" if !Self::who_needs_snapshot(&req.params) => {
                return req.params["rex_block_id"]
                    .as_str()
                    .is_some_and(|bid| self.store.block_may_auto_adopt(bid).unwrap_or(false));
            }
            "session_report" => {
                let Ok(p) = parse_params::<SessionReportParams>(&req.params) else {
                    return false;
                };
                if p.expected.is_some() || p.native_session_id.trim().is_empty() {
                    return false;
                }
                let seat = req.caller.target_seat(p.rex_session_id, p.rex_block_id);
                if seat.rex_block_id.as_deref().is_some_and(|bid| {
                    self.store.block_is_unbound(bid).unwrap_or(false)
                        && self
                            .store
                            .has_lost_native_session(&p.native_session_id)
                            .unwrap_or(false)
                }) {
                    return true;
                }
                seat
            }
            "whoami" | "tell" | "ask"
                if req.caller.sender_id.is_none()
                    && req.caller.native_session_id.is_none()
                    && req.params["from_operator"] != true =>
            {
                req.caller.clone()
            }
            _ => return false,
        };
        target
            .rex_session_id
            .as_ref()
            .is_none_or(|sid| policy.allows_known_agents(sid))
            && target
                .rex_block_id
                .as_ref()
                .is_some_and(|bid| self.store.block_may_auto_adopt(bid).unwrap_or(false))
    }

    /// Try to automatically re-link an unbound live non-shell harness block reporting a
    /// `native_session_id` to a unique `lost` continuable logical agent.
    ///
    /// Returns `Ok(None)` when the request is not eligible for re-linking (already bound,
    /// bare shell, unknown/mismatched backend, or no matching `lost` candidate), so callers
    /// can fall through to normal `auto_adopt` / `session_report`. Returns `Err(...)` when a
    /// match is ambiguous or collides with a non-default custom block label.
    pub(crate) fn try_relink_session_report_with_snapshot(
        &mut self,
        caller: &CallerContext,
        params: &Value,
        snapshot: &RexSnapshot,
        now_ms: i64,
    ) -> Result<Option<AutoAdoptResult>, ServiceError> {
        let Ok(p) = parse_params::<SessionReportParams>(params) else {
            return Ok(None);
        };
        if p.expected.is_some() || p.native_session_id.trim().is_empty() {
            return Ok(None);
        }
        let target = caller.target_seat(p.rex_session_id, p.rex_block_id);
        let Some(block_id) = target.rex_block_id.as_deref() else {
            return Ok(None);
        };
        if !self.store.block_is_unbound(block_id)? {
            return Ok(None);
        }
        let Some(block) = snapshot.blocks.iter().find(|b| {
            b.block_id == block_id
                && target
                    .rex_session_id
                    .as_deref()
                    .is_none_or(|sid| b.session_id == sid)
        }) else {
            return Ok(None);
        };
        if block.is_remote_host(snapshot.host_id.as_deref()) {
            return Ok(None);
        }
        let Some((cwd, backend_kind)) = relink_backend_for_block(block, &p.backend) else {
            return Ok(None);
        };
        let (agent_id, public_name, resolved_backend) = match self
            .store
            .native_session_relink_candidate(&p.native_session_id, backend_kind, cwd, block_id)?
        {
            NativeSessionRelinkLookup::None => return Ok(None),
            NativeSessionRelinkLookup::Ambiguous(names) => {
                return Err(ServiceError::Invalid {
                    code: "ambiguous_relink",
                    message: format!(
                        "native session `{}` matches multiple lost agents ({}); run `crest adopt --logical-id ...` explicitly",
                        p.native_session_id,
                        names.join(", ")
                    ),
                });
            }
            NativeSessionRelinkLookup::Unique {
                agent_id,
                public_name,
                backend_kind,
            } => (agent_id, public_name, backend_kind),
        };
        if !is_default_rex_label(&block.label) && block.label != public_name {
            return Err(ServiceError::Invalid {
                code: "label_conflict",
                message: format!(
                    "Rex block ({}, {}) already carries label `{}`; expected empty/default or `{public_name}` before re-linking",
                    block.session_id, block.block_id, block.label
                ),
            });
        }
        let prepared = self.adopt_block(
            &snapshot.instance_id,
            snapshot.host_id.as_deref(),
            block,
            AdoptParams {
                logical_id: Some(agent_id),
                name: Some(public_name.clone()),
                backend: Some(resolved_backend),
                parentless: true,
                ..AdoptParams::default()
            },
            now_ms,
        )?;
        let mut pending_labels = Vec::new();
        let mut window_repairs = Vec::new();
        match prepared {
            PreparedAdopt::NeedsLabel { .. } => pending_labels.push(prepared),
            PreparedAdopt::Ready(_, repairs) => {
                window_repairs.extend(repairs);
                if let Some(repair) = default_window_repair(block, &public_name) {
                    window_repairs.push(repair);
                }
            }
        }
        Ok(Some(AutoAdoptResult {
            pending_labels,
            window_repairs,
        }))
    }

    pub(crate) fn auto_adopt(
        &mut self,
        snapshot: &RexSnapshot,
        policy: &AutoAdoptPolicy,
        now_ms: i64,
    ) -> Result<AutoAdoptResult, ServiceError> {
        let mut counts = HashMap::new();
        for block in &snapshot.blocks {
            if !block.exited
                && !block.is_remote_host(snapshot.host_id.as_deref())
                && policy.allows_known_agents(&block.session_id)
            {
                *counts.entry(&block.label).or_insert(0_u32) += 1;
            }
        }

        let mut pending_labels = Vec::new();
        let mut window_repairs = Vec::new();
        let mut newly_claimed = Vec::new();

        // Pass 1: fresh custom-labeled blocks (direct programs in opted-in sessions,
        // or known agent harnesses in any non-excluded session).
        self.adopt_fresh_custom_blocks(
            snapshot,
            policy,
            &counts,
            now_ms,
            &mut window_repairs,
            &mut newly_claimed,
        )?;

        // Pass 2: shell-hosted lost known agents re-launched on the same seat and same cwd.
        self.readopt_lost_shell_agents(
            snapshot,
            policy,
            &counts,
            now_ms,
            &mut pending_labels,
            &mut window_repairs,
            &mut newly_claimed,
        )?;

        // Pass 3: fresh default-labeled known coding-agent harnesses get a unique
        // cwd-derived alias and an intent-before-effect Rex block label update.
        self.adopt_fresh_default_blocks(
            snapshot,
            policy,
            now_ms,
            &mut pending_labels,
            &newly_claimed,
        )?;

        Ok(AutoAdoptResult {
            pending_labels,
            window_repairs,
        })
    }

    fn adopt_fresh_custom_blocks(
        &mut self,
        snapshot: &RexSnapshot,
        policy: &AutoAdoptPolicy,
        counts: &HashMap<&String, u32>,
        now_ms: i64,
        window_repairs: &mut Vec<LabelRepair>,
        newly_claimed: &mut Vec<String>,
    ) -> Result<(), ServiceError> {
        for block in &snapshot.blocks {
            if block.is_remote_host(snapshot.host_id.as_deref())
                || !policy.allows_known_agents(&block.session_id)
                || counts.get(&block.label) != Some(&1)
            {
                continue;
            }
            let direct_ok =
                policy.allows_direct_custom(&block.session_id) && is_agent_terminal(block);
            let known_backend = known_agent_backend(block);
            let known_custom_ok = known_backend.is_some()
                && !is_default_rex_label(&block.label)
                && valid_crest_name(&block.label);
            if (!direct_ok && !known_custom_ok)
                || !self.store.block_unclaimed(&block.block_id)?
                || !self.store.unclaimed(&block.label, Some(&block.block_id))?
            {
                continue;
            }
            let binding = self.adopt_block(
                &snapshot.instance_id,
                snapshot.host_id.as_deref(),
                block,
                AdoptParams {
                    name: Some(block.label.clone()),
                    backend: known_backend.map(str::to_string),
                    parentless: true,
                    ..AdoptParams::default()
                },
                now_ms,
            )?;
            debug_assert!(matches!(binding, PreparedAdopt::Ready(_, _)));
            if let PreparedAdopt::Ready(_, repairs) = binding {
                window_repairs.extend(repairs);
            }
            if let Some(repair) = default_window_repair(block, &block.label) {
                window_repairs.push(repair);
            }
            newly_claimed.push(block.label.clone());
        }
        Ok(())
    }

    fn adopt_fresh_default_blocks(
        &mut self,
        snapshot: &RexSnapshot,
        policy: &AutoAdoptPolicy,
        now_ms: i64,
        pending_labels: &mut Vec<PreparedAdopt>,
        newly_claimed: &[String],
    ) -> Result<(), ServiceError> {
        let default_candidates: Vec<&BlockObservation> = snapshot
            .blocks
            .iter()
            .filter(|block| {
                !block.is_remote_host(snapshot.host_id.as_deref())
                    && policy.allows_known_agents(&block.session_id)
                    && is_default_rex_label(&block.label)
                    && known_agent_backend(block).is_some()
            })
            .collect();
        if default_candidates.is_empty() {
            return Ok(());
        }

        let mut taken: HashSet<String> = self.store.all_claimed_names()?.into_iter().collect();
        taken.extend(newly_claimed.iter().cloned());
        for block in &snapshot.blocks {
            if !block.exited && !is_default_rex_label(&block.label) {
                taken.insert(block.label.clone());
            }
        }

        for block in default_candidates {
            if !self.store.block_unclaimed(&block.block_id)? {
                continue;
            }
            let Some(backend) = known_agent_backend(block) else {
                continue;
            };
            let Some(cwd) = block.cwd.as_deref() else {
                continue;
            };
            let Ok(derived) = aligned_live_name(cwd, &block.block_id, &taken) else {
                continue;
            };
            if !self.store.unclaimed(&derived, Some(&block.block_id))? {
                continue;
            }
            let prepared = self.adopt_block(
                &snapshot.instance_id,
                snapshot.host_id.as_deref(),
                block,
                AdoptParams {
                    name: Some(derived.clone()),
                    backend: Some(backend.to_string()),
                    parentless: true,
                    ..AdoptParams::default()
                },
                now_ms,
            )?;
            taken.insert(derived);
            if matches!(prepared, PreparedAdopt::NeedsLabel { .. }) {
                pending_labels.push(prepared);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn readopt_lost_shell_agents(
        &mut self,
        snapshot: &RexSnapshot,
        policy: &AutoAdoptPolicy,
        counts: &HashMap<&String, u32>,
        now_ms: i64,
        pending_labels: &mut Vec<PreparedAdopt>,
        window_repairs: &mut Vec<LabelRepair>,
        newly_claimed: &mut Vec<String>,
    ) -> Result<(), ServiceError> {
        for block in &snapshot.blocks {
            if block.is_remote_host(snapshot.host_id.as_deref())
                || !policy.allows_known_agents(&block.session_id)
            {
                continue;
            }
            let Some(backend) = known_agent_backend(block) else {
                continue;
            };
            let Some(cwd) = block.cwd.as_deref() else {
                continue;
            };
            let Some((agent_id, public_name)) = self.store.shell_hosted_readopt_candidate(
                &snapshot.instance_id,
                &block.block_id,
                cwd,
            )?
            else {
                continue;
            };
            if newly_claimed.iter().any(|claimed| claimed == &public_name) {
                continue;
            }
            let is_default_lbl = is_default_rex_label(&block.label);
            if !is_default_lbl
                && (block.label != public_name || counts.get(&block.label) != Some(&1))
            {
                continue;
            }
            let prepared = self.adopt_block(
                &snapshot.instance_id,
                snapshot.host_id.as_deref(),
                block,
                AdoptParams {
                    logical_id: Some(agent_id),
                    name: Some(public_name.clone()),
                    backend: Some(backend.to_string()),
                    parentless: true,
                    ..AdoptParams::default()
                },
                now_ms,
            )?;
            newly_claimed.push(public_name.clone());
            match prepared {
                PreparedAdopt::NeedsLabel { .. } => pending_labels.push(prepared),
                PreparedAdopt::Ready(_, repairs) => {
                    window_repairs.extend(repairs);
                    if let Some(repair) = default_window_repair(block, &public_name) {
                        window_repairs.push(repair);
                    }
                }
            }
        }
        Ok(())
    }
}

fn default_window_repair(block: &BlockObservation, public_name: &str) -> Option<LabelRepair> {
    if block.window_block_count != 1
        || !block
            .window_label
            .as_deref()
            .is_some_and(is_default_rex_window_label)
    {
        return None;
    }
    Some(LabelRepair {
        session_id: block.session_id.clone(),
        block_id: block.block_id.clone(),
        block_label: public_name.to_string(),
        window_label: public_name.to_string(),
        only_if_block_label: Some(public_name.to_string()),
        replaceable_window_labels: Vec::new(),
        rex_instance_id: None,
    })
}

fn relink_backend_for_block<'a>(
    block: &'a BlockObservation,
    reported_backend: &'a str,
) -> Option<(&'a str, &'a str)> {
    // Never bind a bare restored shell or exited block.
    let cwd = block
        .cwd
        .as_deref()
        .filter(|cwd| Path::new(cwd).is_absolute())?;
    if block.exited
        || block.creator_name != REX_TERMINAL_CREATOR
        || block.foreground_pid.is_none_or(|pid| pid <= 0)
        || is_shell_program(block.foreground_name.as_deref())
    {
        return None;
    }
    let detected = known_agent_backend(block);
    let reported = reported_backend.trim();
    let backend = if !reported.is_empty() && !reported.eq_ignore_ascii_case("unknown") {
        if let Some(det) = detected
            && !det.eq_ignore_ascii_case(reported)
        {
            return None;
        }
        reported
    } else {
        detected?
    };
    Some((cwd, backend))
}

fn is_agent_terminal(block: &BlockObservation) -> bool {
    !block.exited
        && block.creator_name == REX_TERMINAL_CREATOR
        && !is_default_rex_label(&block.label)
        && valid_crest_name(&block.label)
        && block
            .cwd
            .as_deref()
            .is_some_and(|cwd| Path::new(cwd).is_absolute())
        && block.child_pid.is_some_and(|pid| pid > 0)
        && block.child_pid == block.foreground_pid
        && !is_shell_program(block.foreground_name.as_deref())
}

/// Detect whether `block` currently has a recognized coding-agent harness in the foreground.
fn known_agent_backend(block: &BlockObservation) -> Option<&'static str> {
    if block.exited
        || block.creator_name != REX_TERMINAL_CREATOR
        || !block
            .cwd
            .as_deref()
            .is_some_and(|cwd| Path::new(cwd).is_absolute())
        || block.foreground_pid.is_none_or(|pid| pid <= 0)
        || is_shell_program(block.foreground_name.as_deref())
    {
        return None;
    }

    if let Some(fg_name) = block
        .foreground_name
        .as_deref()
        .and_then(|name| Path::new(name).file_name())
        .and_then(|name| name.to_str())
    {
        let normalized = fg_name.trim_start_matches('-').to_ascii_lowercase();
        if let Some(kind) = match normalized.as_str() {
            "agy" => Some("agy"),
            "claude" => Some("claude"),
            "codex" => Some("codex"),
            "opencode" => Some("opencode"),
            "pi" => Some("pi"),
            "grok" => Some("grok"),
            _ => None,
        } {
            return Some(kind);
        }
    }

    block
        .osc_status
        .as_ref()
        .and_then(|status| status.app.as_deref())
        .and_then(|app| match app.trim().to_ascii_lowercase().as_str() {
            "antigravity" | "agy" => Some("agy"),
            "claude" | "claude-code" => Some("claude"),
            "codex" => Some("codex"),
            "opencode" => Some("opencode"),
            "pi" => Some("pi"),
            "grok" => Some("grok"),
            _ => None,
        })
}

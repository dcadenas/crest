//! Automatic registration is scoped to Rex sessions dedicated to agents.
//! A native harness hook can add a thread ID, but is never required for binding.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::LazyLock;

use super::{
    AdoptParams, CrestService, PreparedAdopt, RpcRequest, ServiceError, SessionReportParams,
    parse_params,
};
use crate::name::{is_default_rex_label, valid_crest_name};
use crate::rex::{BlockObservation, REX_TERMINAL_CREATOR, RexSnapshot};

impl CrestService {
    /// An agent can invoke its first hook or ask for its ID before the first
    /// periodic observation. Existing bindings stay on the normal fast path.
    pub(crate) fn needs_registration_scan(&self, req: &RpcRequest, sessions: &[String]) -> bool {
        if sessions.is_empty() {
            return false;
        }
        // A registered sender can address a just-launched peer before the
        // next periodic observation. Do not refresh a known or retired name.
        let lookup = match req.method.as_str() {
            "ask" | "tell" => req.params["recipient"].as_str(),
            "who" if req.params["resolve"] == true => req.params["name"].as_str(),
            _ => None,
        };
        if let Some(name) = lookup
            && self.store.unclaimed(name, None).unwrap_or(false)
        {
            return true;
        }
        let target = match req.method.as_str() {
            "who" if !Self::who_needs_snapshot(&req.params) => {
                return req.params["rex_block_id"]
                    .as_str()
                    .is_some_and(|bid| matches!(self.store.rex_session_for_block(bid), Ok(None)));
            }
            "session_report" => {
                let Ok(p) = parse_params::<SessionReportParams>(&req.params) else {
                    return false;
                };
                if p.expected.is_some() || p.native_session_id.trim().is_empty() {
                    return false;
                }
                req.caller.target_seat(p.rex_session_id, p.rex_block_id)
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
            .is_none_or(|sid| sessions.contains(sid))
            && target
                .rex_block_id
                .as_ref()
                .is_some_and(|bid| matches!(self.store.rex_session_for_block(bid), Ok(None)))
    }

    pub(crate) fn auto_adopt(
        &mut self,
        snapshot: &RexSnapshot,
        sessions: &[String],
        now_ms: i64,
    ) -> Result<(), ServiceError> {
        if sessions.is_empty() {
            return Ok(());
        }
        let mut counts = HashMap::new();
        for block in &snapshot.blocks {
            if !block.exited && sessions.contains(&block.session_id) {
                *counts.entry(&block.label).or_insert(0_u32) += 1;
            }
        }
        for block in &snapshot.blocks {
            if !sessions.contains(&block.session_id)
                || counts.get(&block.label) != Some(&1)
                || !is_agent_terminal(block)
                || !self.store.unclaimed(&block.label, Some(&block.block_id))?
            {
                continue;
            }
            // No label writes or launches. The same daemon serializes this
            // check and the binding transaction with manual lifecycle requests.
            let binding = self.adopt_block(
                &snapshot.instance_id,
                block,
                AdoptParams {
                    name: Some(block.label.clone()),
                    parentless: true,
                    ..AdoptParams::default()
                },
                now_ms,
            )?;
            debug_assert!(matches!(binding, PreparedAdopt::Ready(_)));
        }
        Ok(())
    }
}

fn is_agent_terminal(block: &BlockObservation) -> bool {
    if block.exited
        || block.creator_name != REX_TERMINAL_CREATOR
        || is_default_rex_label(&block.label)
        || !valid_crest_name(&block.label)
        || !block
            .cwd
            .as_deref()
            .is_some_and(|cwd| Path::new(cwd).is_absolute())
        || block.child_pid.is_none_or(|pid| pid <= 0)
        || block.child_pid != block.foreground_pid
    {
        return false;
    }
    // A shell may return to a prompt at any time. Require the agent itself
    // to own the terminal, as with `rex run --shell=none` or shell `exec`.
    let Some(program) = block
        .foreground_name
        .as_deref()
        .and_then(|name| Path::new(name).file_name())
        .and_then(|name| name.to_str())
    else {
        return false;
    };
    let name = program.trim_start_matches('-');
    !matches!(name, "" | "login" | "crestd") && !SHELLS.contains(name)
}

// Custom labels in a selected session are the operator's declaration of
// intent. Also avoid registering a prompt while waiting for a shell exec.
// Use whole program names: an arbitrary client can itself end in "sh".
static SHELLS: LazyLock<HashSet<String>> = LazyLock::new(|| {
    let system = std::fs::read_to_string("/etc/shells").unwrap_or_default();
    let user = std::env::var("SHELL").unwrap_or_default();
    let common = "sh bash zsh fish ash dash csh tcsh ksh ksh93 mksh pdksh yash osh xonsh elvish nu pwsh powershell";
    common
        .split_whitespace()
        .chain(system.lines().map(str::trim).filter(|s| s.starts_with('/')))
        .chain([user.as_str()])
        .filter_map(|s| Path::new(s).file_name()?.to_str().map(str::to_owned))
        .collect()
});

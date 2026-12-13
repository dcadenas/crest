//! Automatic registration is scoped to Rex sessions dedicated to agents.
//! A native harness hook can add a thread ID, but is never required for binding.

use std::collections::HashMap;
use std::path::Path;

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
        let target = match req.method.as_str() {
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
                || !self.store.unclaimed_block(&block.block_id, &block.label)?
            {
                continue;
            }
            // No label writes or launches. The same daemon serializes this
            // check and the binding transaction with manual lifecycle requests.
            let binding = self.adopt_block(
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
    !matches!(
        program.trim_start_matches('-'),
        "" | "login"
            | "sh"
            | "bash"
            | "zsh"
            | "fish"
            | "ash"
            | "dash"
            | "csh"
            | "tcsh"
            | "ksh"
            | "nu"
            | "pwsh"
            | "crestd"
    )
}

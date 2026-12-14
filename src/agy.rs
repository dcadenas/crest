//! Native Antigravity conversation reports from a Rex terminal.

use std::io::Read;

use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::domain::{IncarnationId, IncarnationState};
use crate::service::CallerContext;
use crate::store::AgentRecord;

/// Deserialize only routing metadata. A hook can also contain the entire user prompt.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    hook_event_name: String,
    invocation_num: Option<u64>,
    conversation_id: String,
    root_conversation_id: String,
}

impl Event {
    fn root_turn(self) -> Option<String> {
        let first = match self.hook_event_name.as_str() {
            "PreInvocation" => self.invocation_num == Some(0),
            "SessionStart" => true,
            _ => false,
        };
        let id = Uuid::try_parse(&self.conversation_id).ok()?;
        (first
            && !id.is_nil()
            && id.to_string() == self.conversation_id
            && self.conversation_id == self.root_conversation_id)
            .then_some(self.conversation_id)
    }
}

/// A hook may be installed globally. Ignore other terminals and child conversations.
/// Recheck the observed incarnation and previous thread in the write transaction.
pub(crate) fn report(
    input: impl Read,
    caller: &CallerContext,
    launch: Option<&str>,
    mut rpc: impl FnMut(&str, Value) -> Result<Value, String>,
) -> Result<(), String> {
    let Some(block) = caller.rex_block_id.as_ref() else {
        return Ok(());
    };
    let Some(thread) = serde_json::from_reader::<_, Event>(input)
        .ok()
        .and_then(Event::root_turn)
    else {
        return Ok(());
    };
    let pinned = launch
        .map(str::parse::<IncarnationId>)
        .transpose()
        .map_err(|_| "invalid Crest incarnation")?;
    // A Crest launch can report during --wait-ready. A manually adopted
    // terminal has no launch ID and must already have a ready binding.
    let selector = match pinned {
        Some(id) => json!({"incarnation_id":id}),
        None => json!({"rex_block_id":block}),
    };
    let seat: AgentRecord =
        serde_json::from_value(rpc("who", selector)?).map_err(|e| e.to_string())?;
    let Some(inc) = seat.incarnation_id else {
        return Ok(());
    };
    if seat.rex_block_id.as_ref() != Some(block)
        || pinned.is_some_and(|id| id != inc)
        || caller.rex_session_id.is_some() && caller.rex_session_id != seat.rex_session_id
        || !matches!(
            seat.incarnation_state,
            Some(IncarnationState::Starting | IncarnationState::Ready)
        )
        || seat.backend_kind.as_deref() != Some("agy")
        || seat.native_session_id.as_ref() == Some(&thread)
    {
        return Ok(());
    }
    rpc(
        "session_report",
        json!({
            "backend":"agy", "native_session_id":thread,
            "rex_block_id":block, "rex_session_id":seat.rex_session_id,
            "expected":{"incarnation_id":inc,"native_session_id":seat.native_session_id}
        }),
    )?;
    Ok(())
}

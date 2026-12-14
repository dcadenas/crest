//! Socket-inbox waiter lifecycle and ask-pull lease/sink storage logic.

use std::collections::HashSet;

use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::domain::{
    AgentId, DeliveryId, DeliveryOutcome, DeliveryRowTransport, DeliveryTransport, IncarnationId,
    LeaseId, MessageId, MessageKind, ObligationState, ReplyDelivery,
};
use crate::envelope;
use crate::name::valid_crest_name;
use crate::store::{
    AgentRecord, NewMessageSpec, QueuedDelivery, Store, StoreError,
    advance_obligation_on_accepted_ids_tx, ensure_name_not_held_live_tx,
    insert_message_and_delivery_in_tx, load_agent_by_id, load_agent_by_id_tx,
    load_queued_delivery_tx,
};

/// Default grace period before a disconnected `socket_inbox` waiter is auto-retired (5 minutes).
pub const DEFAULT_WAITER_GRACE_MS: i64 = 5 * 60 * 1000;

/// Result of retiring a `socket_inbox` waiter (explicitly or on disconnect grace expiry).
#[derive(Debug, Clone)]
pub struct WaiterRetireOutcome {
    pub agent_id: AgentId,
    pub targeting_ended: bool,
    pub cancelled_asks: usize,
    pub owing_deliveries: Vec<(QueuedDelivery, String)>,
    pub socket_notified_agents: Vec<AgentId>,
}

/// Queued `socket_inbox` delivery streamed as an `inbox.delivery` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SocketInboxDelivery {
    pub delivery_id: DeliveryId,
    pub message_id: MessageId,
    pub kind: MessageKind,
    pub sender_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<MessageId>,
    pub body: String,
    pub envelope_text: String,
    pub created_at_ms: i64,
}

/// Parameters for recording a pull-delivered reply into `ask_pull_events`.
#[derive(Debug, Clone, Copy)]
pub struct NewAskPullReply<'a> {
    pub ask_id: MessageId,
    pub sender: &'a AgentRecord,
    pub sender_source: &'static str,
    pub waiting_agent: &'a AgentRecord,
    pub is_final: bool,
    pub body: &'a str,
    pub envelope_text: &'a str,
    pub now_ms: i64,
}

/// Lease returned by `replies.claim`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskPullLeaseResult {
    pub lease_id: LeaseId,
    pub ask_message_id: MessageId,
    pub waiting_agent_id: AgentId,
    pub claimed_at_ms: i64,
}

/// Single event entry from `ask_pull_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskPullEvent {
    pub seq: i64,
    pub ask_message_id: MessageId,
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub event_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_incarnation_id: Option<IncarnationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_public_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_source: Option<String>,
    pub body: String,
    pub created_at_ms: i64,
}

/// Non-destructive cursor read result from `replies.poll`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskPullPollResult {
    pub ask_message_id: MessageId,
    pub status: String,
    pub events: Vec<AskPullEvent>,
    pub next_cursor: i64,
    pub obligation_state: ObligationState,
}

/// Exact-once acknowledgement receipt returned by `replies.ack`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskPullAckResult {
    pub ask_message_id: MessageId,
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub event_kind: String,
    pub obligation_state: ObligationState,
}

impl Store {
    /// Register a new logical agent using `socket_inbox` transport.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on invalid alias, invalid parentage, alias collision, or SQLite error.
    pub fn register_waiter(
        &mut self,
        public_name: &str,
        parent_agent_id: Option<AgentId>,
        parentless: bool,
        persistent: bool,
        now_ms: i64,
    ) -> Result<AgentRecord, StoreError> {
        if !valid_crest_name(public_name) {
            return Err(StoreError::Conflict {
                code: "invalid_name",
                message: format!(
                    "invalid Crest alias `{public_name}`; aliases match ^[a-z][a-z0-9_-]{{0,31}}$"
                ),
            });
        }
        if parentless == parent_agent_id.is_some() {
            return Err(StoreError::Conflict {
                code: "invalid_parentage",
                message: "waiter-register requires exactly one of --parentless or --parent-id"
                    .into(),
            });
        }
        if let Some(pid) = parent_agent_id {
            let _ = load_agent_by_id(&self.conn, pid)?;
        }

        let tx = self.conn.transaction()?;
        ensure_name_not_held_live_tx(&tx, public_name, None, None)?;
        tx.execute(
            "INSERT INTO agents (
                 public_name, home_cwd, parent_agent_id, parentless,
                 delivery_transport, created_at_ms, waiter_last_contact_ms, waiter_persistent
             ) VALUES (?1, '', ?2, ?3, 'socket_inbox', ?4, ?4, ?5)",
            params![
                public_name,
                parent_agent_id,
                i64::from(parentless),
                now_ms,
                persistent
            ],
        )?;
        let agent_id =
            AgentId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        let rec = load_agent_by_id_tx(&tx, agent_id)?;
        tx.commit()?;
        Ok(rec)
    }

    /// Resolve a `socket_inbox` waiter by ID or active alias and retire it.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on missing/non-waiter target, alias ambiguity, or SQLite failure.
    pub fn retire_waiter(
        &mut self,
        agent_id: AgentId,
        now_ms: i64,
    ) -> Result<WaiterRetireOutcome, StoreError> {
        let tx = self.conn.transaction()?;
        let agent = load_agent_by_id_tx(&tx, agent_id)?;
        if agent.delivery_transport != DeliveryTransport::SocketInbox {
            return Err(StoreError::Conflict {
                code: "incompatible_transport",
                message: format!(
                    "agent `{}` (id={agent_id}) uses `{}` and is not a socket_inbox waiter",
                    agent.public_name, agent.delivery_transport
                ),
            });
        }

        let already_retired: Option<i64> = tx
            .query_row(
                "SELECT waiter_retired_at_ms FROM agents WHERE id = ?1",
                params![agent_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        if already_retired.is_some() {
            return Ok(WaiterRetireOutcome {
                agent_id,
                targeting_ended: false,
                cancelled_asks: 0,
                owing_deliveries: Vec::new(),
                socket_notified_agents: Vec::new(),
            });
        }

        tx.execute(
            "UPDATE agents SET waiter_retired_at_ms = ?1, archived_at_ms = ?1 WHERE id = ?2",
            params![now_ms, agent_id],
        )?;
        tx.execute(
            "UPDATE deliveries
             SET outcome = 'failed', error_message = 'target_unavailable', updated_at_ms = ?1
             WHERE target_agent_id = ?2
               AND delivery_transport = 'socket_inbox'
               AND outcome = 'queued'",
            params![now_ms, agent_id],
        )?;

        let cancelled = cancel_waiter_asks_tx(&tx, agent_id, now_ms)?;
        if cancelled.cancelled_asks > 0 {
            let summary = format!(
                "socket waiter `{}` (agent {agent_id}) retired with {} open ask(s) cancelled",
                agent.public_name, cancelled.cancelled_asks
            );
            tx.execute(
                "INSERT INTO operator_notices (kind, agent_id, summary, created_at_ms)
                 VALUES ('waiter_retired', ?1, ?2, ?3)",
                params![agent_id, summary, now_ms],
            )?;
        }
        tx.commit()?;
        Ok(WaiterRetireOutcome {
            agent_id,
            targeting_ended: true,
            cancelled_asks: cancelled.cancelled_asks,
            owing_deliveries: cancelled.owing_deliveries,
            socket_notified_agents: cancelled.socket_notified_agents,
        })
    }

    /// Record active `inbox.claim` contact on `agent_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if `agent_id` is not an active `socket_inbox` waiter.
    pub fn claim_socket_inbox(
        &mut self,
        agent_id: AgentId,
        now_ms: i64,
    ) -> Result<AgentRecord, StoreError> {
        let rec = load_agent_by_id(&self.conn, agent_id)?;
        if rec.delivery_transport != DeliveryTransport::SocketInbox || !rec.addressable {
            return Err(StoreError::Conflict {
                code: "not_active_socket_waiter",
                message: format!("agent {agent_id} is not an active `socket_inbox` waiter"),
            });
        }
        self.touch_waiter_contact(agent_id, now_ms)?;
        Ok(rec)
    }

    /// Update `waiter_last_contact_ms` for an active `socket_inbox` waiter.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn touch_waiter_contact(
        &mut self,
        agent_id: AgentId,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE agents SET waiter_last_contact_ms = ?1
             WHERE id = ?2 AND delivery_transport = 'socket_inbox' AND waiter_retired_at_ms IS NULL",
            params![now_ms, agent_id],
        )?;
        Ok(())
    }

    /// Auto-retire disconnected `socket_inbox` waiters whose last contact aged past `grace_ms`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn sweep_expired_waiters(
        &mut self,
        connected: &HashSet<AgentId>,
        grace_ms: i64,
        now_ms: i64,
    ) -> Result<Vec<WaiterRetireOutcome>, StoreError> {
        let candidates: Vec<AgentId> = {
            let mut stmt = self.conn.prepare_cached(
                "SELECT id FROM agents
                 WHERE delivery_transport = 'socket_inbox'
                   AND archived_at_ms IS NULL
                   AND waiter_retired_at_ms IS NULL
                   AND waiter_persistent = 0
                   AND COALESCE(waiter_last_contact_ms, created_at_ms) + ?1 <= ?2",
            )?;
            let rows = stmt.query_map(params![grace_ms, now_ms], |r| r.get(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let mut outcomes = Vec::new();
        for agent_id in candidates {
            if !connected.contains(&agent_id) {
                outcomes.push(self.retire_waiter(agent_id, now_ms)?);
            }
        }
        Ok(outcomes)
    }

    /// List due `queued` `socket_inbox` deliveries for `agent_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite error.
    pub fn list_due_socket_deliveries(
        &self,
        agent_id: AgentId,
        now_ms: i64,
    ) -> Result<Vec<SocketInboxDelivery>, StoreError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT d.id, d.message_id, m.kind, COALESCE(s.public_name, 'operator'),
                    m.reply_to_message_id, m.body, m.envelope_text, m.created_at_ms
             FROM deliveries d
             JOIN messages m ON m.id = d.message_id
             LEFT JOIN agents s ON s.id = m.sender_agent_id
             WHERE d.target_agent_id = ?1
               AND d.delivery_transport = 'socket_inbox'
               AND d.outcome = 'queued'
               AND d.scheduled_at_ms <= ?2
             ORDER BY d.scheduled_at_ms ASC, d.id ASC",
        )?;
        let rows = stmt.query_map(params![agent_id, now_ms], |r| {
            Ok(SocketInboxDelivery {
                delivery_id: r.get(0)?,
                message_id: r.get(1)?,
                kind: r.get(2)?,
                sender_name: r.get(3)?,
                reply_to_message_id: r.get(4)?,
                body: r.get(5)?,
                envelope_text: r.get(6)?,
                created_at_ms: r.get(7)?,
            })
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Acknowledge a queued `socket_inbox` delivery and resolve any correlated `final_reply`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if delivery does not belong to this waiter or SQLite fails.
    pub fn ack_socket_delivery(
        &mut self,
        agent_id: AgentId,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<Value, StoreError> {
        let tx = self.conn.transaction()?;
        let row: Option<(
            AgentId,
            DeliveryRowTransport,
            DeliveryOutcome,
            MessageId,
            MessageKind,
            Option<MessageId>,
        )> = tx
            .query_row(
                "SELECT d.target_agent_id, d.delivery_transport, d.outcome, d.message_id,
                        m.kind, m.reply_to_message_id
                 FROM deliveries d
                 JOIN messages m ON m.id = d.message_id
                 WHERE d.id = ?1",
                params![delivery_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()?;
        let (target_id, transport, outcome, message_id, kind, reply_to) = row.ok_or_else(|| {
            StoreError::NotFound(format!("socket delivery {delivery_id} not found"))
        })?;
        if target_id != agent_id || transport != DeliveryRowTransport::SocketInbox {
            return Err(StoreError::Conflict {
                code: "wrong_waiter",
                message: format!(
                    "delivery {delivery_id} is not a `socket_inbox` delivery for agent {agent_id}"
                ),
            });
        }
        if outcome == DeliveryOutcome::Queued {
            tx.execute(
                "UPDATE deliveries
                 SET outcome = 'accepted', submission_evidence = 'observed', hold_reason = NULL, updated_at_ms = ?1
                 WHERE id = ?2 AND outcome = 'queued'",
                params![now_ms, delivery_id],
            )?;
            advance_obligation_on_accepted_ids_tx(&tx, message_id, kind, reply_to, now_ms)?;
        }
        tx.execute(
            "UPDATE agents SET waiter_last_contact_ms = ?1 WHERE id = ?2",
            params![now_ms, agent_id],
        )?;
        tx.commit()?;
        Ok(json!({
            "delivery_id": delivery_id,
            "message_id": message_id,
            "outcome": "accepted",
        }))
    }

    /// Record a reply into an `ask_pull` sink without touching any Rex block.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or state validation failure.
    pub fn create_ask_pull_reply(
        &mut self,
        spec: NewAskPullReply<'_>,
    ) -> Result<(MessageId, DeliveryId, i64, ObligationState), StoreError> {
        let kind = if spec.is_final {
            MessageKind::FinalReply
        } else {
            MessageKind::ProgressReply
        };
        let event_kind = if spec.is_final {
            "reply_final"
        } else {
            "reply_progress"
        };
        let tx = self.conn.transaction()?;
        crate::store::check_pending_final(&tx, spec.ask_id)?;
        tx.execute(
            "INSERT INTO messages (kind, sender_agent_id, recipient_agent_id, reply_to_message_id, body, envelope_text, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                kind,
                spec.sender.agent_id,
                spec.waiting_agent.agent_id,
                spec.ask_id,
                spec.body,
                spec.envelope_text,
                spec.now_ms
            ],
        )?;
        let message_id =
            MessageId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        tx.execute(
            "INSERT INTO deliveries (
                 message_id, target_agent_id, target_incarnation_id, delivery_transport,
                 scheduled_at_ms, outcome, submission_evidence, created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, NULL, 'ask_pull', ?3, 'queued', 'unchecked', ?3, ?3)",
            params![message_id, spec.waiting_agent.agent_id, spec.now_ms],
        )?;
        let delivery_id =
            DeliveryId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        crate::store::record_reply_sender(&tx, message_id, spec.sender, spec.sender_source)?;
        tx.execute(
            "INSERT INTO ask_pull_events (ask_message_id, message_id, delivery_id, event_kind, body, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![spec.ask_id, message_id, delivery_id, event_kind, spec.body, spec.now_ms],
        )?;
        let seq = tx.last_insert_rowid();
        if !spec.is_final {
            tx.execute(
                "UPDATE obligations
                 SET state = CASE WHEN state = 'open' THEN 'in_progress' ELSE state END,
                     last_activity_at_ms = ?1
                 WHERE ask_message_id = ?2 AND state IN ('open', 'in_progress')",
                params![spec.now_ms, spec.ask_id],
            )?;
        }
        let state: ObligationState = tx.query_row(
            "SELECT state FROM obligations WHERE ask_message_id = ?1",
            params![spec.ask_id],
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok((message_id, delivery_id, seq, state))
    }

    /// Claim or rotate the active exclusive `ask_pull` lease for `ask_id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if `ask_id` is absent, not `pull`, or caller is not `waiting_agent_id`.
    pub fn claim_ask_pull_lease(
        &mut self,
        ask_id: MessageId,
        caller_id: AgentId,
        now_ms: i64,
    ) -> Result<AskPullLeaseResult, StoreError> {
        let tx = self.conn.transaction()?;
        verify_pull_waiter_tx(&tx, ask_id, caller_id)?;
        tx.execute(
            "UPDATE ask_pull_leases
             SET active = 0, superseded_at_ms = ?1
             WHERE ask_message_id = ?2 AND active = 1",
            params![now_ms, ask_id],
        )?;
        tx.execute(
            "INSERT INTO ask_pull_leases (ask_message_id, waiting_agent_id, active, claimed_at_ms)
             VALUES (?1, ?2, 1, ?3)",
            params![ask_id, caller_id, now_ms],
        )?;
        let lease_id =
            LeaseId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
                code: "internal_id",
                message: err.to_string(),
            })?;
        tx.commit()?;
        Ok(AskPullLeaseResult {
            lease_id,
            ask_message_id: ask_id,
            waiting_agent_id: caller_id,
            claimed_at_ms: now_ms,
        })
    }

    /// Read `ask_pull_events` with `seq > after_seq` non-destructively.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on authorization failure, stale lease conflict, or SQLite error.
    pub fn poll_ask_pull_events(
        &self,
        ask_id: MessageId,
        caller_id: AgentId,
        after_seq: i64,
        lease_id: Option<LeaseId>,
    ) -> Result<AskPullPollResult, StoreError> {
        if after_seq < 0 {
            return Err(StoreError::Conflict {
                code: "invalid_cursor",
                message: "--after cursor must be >= 0".into(),
            });
        }
        let (wait_id, reply_delivery, ob_state) = load_obligation_pull_check(&self.conn, ask_id)?;
        if reply_delivery != ReplyDelivery::Pull {
            return Err(StoreError::Conflict {
                code: "not_pull_ask",
                message: format!(
                    "ask {ask_id} uses `{reply_delivery}` rather than `pull`; its replies are injected into the waiting block instead"
                ),
            });
        }
        if wait_id != caller_id {
            return Err(StoreError::Conflict {
                code: "not_waiting_agent",
                message: format!("agent {caller_id} is not the waiting agent on ask {ask_id}"),
            });
        }
        if let Some(lid) = lease_id {
            ensure_active_lease(&self.conn, ask_id, lid, caller_id)?;
        }

        let mut stmt = self.conn.prepare_cached(
            "SELECT e.seq, e.ask_message_id, e.message_id, e.delivery_id, e.event_kind, e.body, e.created_at_ms,
                    m.sender_agent_id, m.sender_incarnation_id, m.sender_public_name, m.sender_source
             FROM ask_pull_events e JOIN messages m ON m.id=e.message_id
             WHERE e.ask_message_id = ?1 AND e.seq > ?2
             ORDER BY e.seq ASC",
        )?;
        let events: Vec<AskPullEvent> = stmt
            .query_map(params![ask_id, after_seq], |r| {
                Ok(AskPullEvent {
                    seq: r.get(0)?,
                    ask_message_id: r.get(1)?,
                    message_id: r.get(2)?,
                    delivery_id: r.get(3)?,
                    event_kind: r.get(4)?,
                    body: r.get(5)?,
                    created_at_ms: r.get(6)?,
                    sender_agent_id: r.get(7)?,
                    sender_incarnation_id: r.get(8)?,
                    sender_public_name: r.get(9)?,
                    sender_source: r.get(10)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = events.last().map_or(after_seq, |ev| ev.seq);
        let status = if events.is_empty() {
            "pending".to_string()
        } else {
            "events".to_string()
        };
        Ok(AskPullPollResult {
            ask_message_id: ask_id,
            status,
            events,
            next_cursor,
            obligation_state: ob_state,
        })
    }

    /// Acknowledge a single `ask_pull` message using an active lease (`exact-once`).
    ///
    /// Resolves the correlated obligation ONLY when `event_kind == 'reply_final'`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on stale lease (`conflict`), duplicate ACK (`conflict`), or missing row.
    pub fn ack_ask_pull_event(
        &mut self,
        ask_id: MessageId,
        message_id: MessageId,
        lease_id: LeaseId,
        caller_id: AgentId,
        now_ms: i64,
    ) -> Result<AskPullAckResult, StoreError> {
        let tx = self.conn.transaction()?;
        verify_pull_waiter_tx(&tx, ask_id, caller_id)?;
        ensure_active_lease_tx(&tx, ask_id, lease_id, caller_id)?;

        let row: Option<(DeliveryId, String, DeliveryOutcome)> = tx
            .query_row(
                "SELECT e.delivery_id, e.event_kind, d.outcome
                 FROM ask_pull_events e
                 JOIN deliveries d ON d.id = e.delivery_id
                 WHERE e.ask_message_id = ?1 AND e.message_id = ?2",
                params![ask_id, message_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let (delivery_id, event_kind, outcome) = row.ok_or_else(|| {
            StoreError::NotFound(format!(
                "pull event for ask {ask_id} message {message_id} not found"
            ))
        })?;
        if outcome != DeliveryOutcome::Queued {
            return Err(StoreError::Conflict {
                code: "already_acked",
                message: format!(
                    "pull event message {message_id} on ask {ask_id} already settled (`{outcome}`); no action needed"
                ),
            });
        }

        let changed = tx.execute(
            "UPDATE deliveries
             SET outcome = 'accepted', submission_evidence = 'observed', updated_at_ms = ?1
             WHERE id = ?2 AND outcome = 'queued'",
            params![now_ms, delivery_id],
        )?;
        if changed == 0 {
            return Err(StoreError::Conflict {
                code: "already_acked",
                message: format!(
                    "pull event message {message_id} already acknowledged; no action needed"
                ),
            });
        }
        if event_kind == "reply_final" {
            tx.execute(
                "UPDATE obligations
                 SET state = 'resolved', resolving_message_id = ?1,
                     reminders_disabled = 1, next_reminder_at_ms = NULL,
                     last_activity_at_ms = ?2
                 WHERE ask_message_id = ?3 AND state IN ('open', 'in_progress')",
                params![message_id, now_ms, ask_id],
            )?;
        }
        let ob_state: ObligationState = tx.query_row(
            "SELECT state FROM obligations WHERE ask_message_id = ?1",
            params![ask_id],
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(AskPullAckResult {
            ask_message_id: ask_id,
            message_id,
            delivery_id,
            event_kind,
            obligation_state: ob_state,
        })
    }
}

pub(crate) fn insert_ask_pull_cancellation_tx(
    tx: &Transaction<'_>,
    ask_id: MessageId,
    waiting_agent_id: AgentId,
    sender_agent_id: Option<AgentId>,
    reason: &str,
    envelope_text: &str,
    now_ms: i64,
) -> Result<(MessageId, DeliveryId), StoreError> {
    tx.execute(
        "INSERT INTO messages (kind, sender_agent_id, recipient_agent_id, reply_to_message_id, body, envelope_text, created_at_ms)
         VALUES ('system_cancellation', ?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            sender_agent_id,
            waiting_agent_id,
            ask_id,
            reason,
            envelope_text,
            now_ms
        ],
    )?;
    let msg_id = MessageId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
        code: "internal_id",
        message: err.to_string(),
    })?;
    tx.execute(
        "INSERT INTO deliveries (
             message_id, target_agent_id, target_incarnation_id, delivery_transport,
             scheduled_at_ms, outcome, submission_evidence, created_at_ms, updated_at_ms
         ) VALUES (?1, ?2, NULL, 'ask_pull', ?3, 'queued', 'unchecked', ?3, ?3)",
        params![msg_id, waiting_agent_id, now_ms],
    )?;
    let del_id = DeliveryId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
        code: "internal_id",
        message: err.to_string(),
    })?;
    tx.execute(
        "INSERT INTO ask_pull_events (ask_message_id, message_id, delivery_id, event_kind, body, created_at_ms)
         VALUES (?1, ?2, ?3, 'cancelled', ?4, ?5)",
        params![ask_id, msg_id, del_id, reason, now_ms],
    )?;
    Ok((msg_id, del_id))
}

struct CancelledWaiterAsks {
    cancelled_asks: usize,
    owing_deliveries: Vec<(QueuedDelivery, String)>,
    socket_notified_agents: Vec<AgentId>,
}

fn cancel_waiter_asks_tx(
    tx: &Transaction<'_>,
    waiter_id: AgentId,
    now_ms: i64,
) -> Result<CancelledWaiterAsks, StoreError> {
    let open_asks: Vec<(MessageId, AgentId)> = {
        let mut stmt = tx.prepare(
            "SELECT ask_message_id, owing_agent_id FROM obligations
             WHERE waiting_agent_id = ?1 AND state IN ('open', 'in_progress')
             ORDER BY ask_message_id ASC",
        )?;
        let rows = stmt.query_map(params![waiter_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let reason = "socket waiter retired";
    let mut owing_deliveries = Vec::new();
    let mut socket_notified_agents = Vec::new();
    let cancelled_asks = open_asks.len();

    for (ask_id, owing_id) in open_asks {
        let owing = load_agent_by_id_tx(tx, owing_id)
            .ok()
            .filter(|a| a.addressable);
        let owing_surfaced = i64::from(owing.is_some());
        tx.execute(
            "UPDATE obligations
             SET state = 'cancelled', cancelled_by_agent_id = ?1, cancellation_reason = ?2,
                 reminders_disabled = 1, next_reminder_at_ms = NULL,
                 cancelled_waiting_surfaced = 1, cancelled_owing_surfaced = ?3,
                 last_activity_at_ms = ?4
             WHERE ask_message_id = ?5",
            params![waiter_id, reason, owing_surfaced, now_ms, ask_id],
        )?;
        if let Some(target) = owing {
            let ask_str = ask_id.to_string();
            let queued = insert_message_and_delivery_in_tx(
                tx,
                NewMessageSpec {
                    kind: MessageKind::SystemCancellation,
                    sender_agent_id: None,
                    recipient: &target,
                    reply_to_message_id: Some(ask_id),
                    body: reason,
                    remind_interval_ms: None,
                    reply_delivery: ReplyDelivery::Inject,
                    now_ms,
                },
                now_ms,
                None,
                None,
                |_| {
                    envelope::render_owing_cancellation(&target.public_name, &ask_str, reason)
                        .map_err(|e| e.to_string())
                },
            )?;
            if target.delivery_transport == DeliveryTransport::SocketInbox {
                socket_notified_agents.push(target.agent_id);
            } else if let Some(item) = load_queued_delivery_tx(tx, queued.delivery_id)? {
                owing_deliveries.push((item, target.public_name));
            }
        }
    }
    Ok(CancelledWaiterAsks {
        cancelled_asks,
        owing_deliveries,
        socket_notified_agents,
    })
}

fn load_obligation_pull_check(
    conn: &rusqlite::Connection,
    ask_id: MessageId,
) -> Result<(AgentId, ReplyDelivery, ObligationState), StoreError> {
    conn.prepare_cached(
        "SELECT waiting_agent_id, reply_delivery, state
         FROM obligations WHERE ask_message_id = ?1",
    )?
    .query_row(params![ask_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    .optional()?
    .ok_or_else(|| StoreError::NotFound(format!("ask {ask_id} not found")))
}

fn verify_pull_waiter_tx(
    tx: &Transaction<'_>,
    ask_id: MessageId,
    caller_id: AgentId,
) -> Result<(), StoreError> {
    let row: Option<(AgentId, ReplyDelivery)> = tx
        .query_row(
            "SELECT waiting_agent_id, reply_delivery FROM obligations WHERE ask_message_id = ?1",
            params![ask_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (wait_id, reply_delivery) =
        row.ok_or_else(|| StoreError::NotFound(format!("ask {ask_id} not found")))?;
    if reply_delivery != ReplyDelivery::Pull {
        return Err(StoreError::Conflict {
            code: "not_pull_ask",
            message: format!(
                "ask {ask_id} uses `{reply_delivery}` rather than `pull`; its replies are injected into the waiting block instead"
            ),
        });
    }
    if wait_id != caller_id {
        return Err(StoreError::Conflict {
            code: "not_waiting_agent",
            message: format!("agent {caller_id} is not the waiting agent on ask {ask_id}"),
        });
    }
    Ok(())
}

fn ensure_active_lease(
    conn: &rusqlite::Connection,
    ask_id: MessageId,
    lease_id: LeaseId,
    caller_id: AgentId,
) -> Result<(), StoreError> {
    let valid: bool = conn
        .prepare_cached(
            "SELECT EXISTS(
                 SELECT 1 FROM ask_pull_leases
                 WHERE id = ?1 AND ask_message_id = ?2 AND waiting_agent_id = ?3 AND active = 1
             )",
        )?
        .query_row(params![lease_id, ask_id, caller_id], |r| r.get(0))?;
    if !valid {
        return Err(StoreError::Conflict {
            code: "stale_lease",
            message: format!(
                "lease {lease_id} is not the active lease for ask {ask_id}; run `crest replies-claim {ask_id}` for the current lease"
            ),
        });
    }
    Ok(())
}

fn ensure_active_lease_tx(
    tx: &Transaction<'_>,
    ask_id: MessageId,
    lease_id: LeaseId,
    caller_id: AgentId,
) -> Result<(), StoreError> {
    let valid: bool = tx
        .prepare_cached(
            "SELECT EXISTS(
                 SELECT 1 FROM ask_pull_leases
                 WHERE id = ?1 AND ask_message_id = ?2 AND waiting_agent_id = ?3 AND active = 1
             )",
        )?
        .query_row(params![lease_id, ask_id, caller_id], |r| r.get(0))?;
    if !valid {
        return Err(StoreError::Conflict {
            code: "stale_lease",
            message: format!(
                "lease {lease_id} is not the active lease for ask {ask_id}; run `crest replies-claim {ask_id}` for the current lease"
            ),
        });
    }
    Ok(())
}

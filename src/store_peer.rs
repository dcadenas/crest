//! Cross-host federation storage: local host identity, peer registry, proxy agents
//! for remote peers, paired obligations, and the peer delivery ledger.

use std::collections::HashMap;

use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::domain::{
    AgentId, DeliveryId, FederationDirection, MessageId, MessageKind, PeerId, PeerTransportKind,
    ReplyDelivery,
};
use crate::store::{
    AgentRecord, NewMessageSpec, QueuedMessage, Store, StoreError,
    advance_obligation_on_accepted_ids_tx, insert_message_and_delivery_in_tx, load_agent_by_id,
    load_agent_by_id_tx,
};

/// Delay before a peer delivery that could not reach the peer is tried again.
pub const PEER_RETRY_BACKOFF_MS: [i64; 4] = [2_000, 5_000, 15_000, 30_000];

/// This host's federation identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalHost {
    /// Persistent random identifier for this Crest database.
    pub host_id: String,
    /// Label this host advertises to peers (a hint; peers use their own names for us).
    pub host_label: String,
}

/// A configured federation peer: another host's `crestd`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRecord {
    pub peer_id: PeerId,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_host_id: Option<String>,
    pub transport: PeerTransportKind,
    pub endpoint: String,
    pub remote_socket: String,
    pub source: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Link between a local ask message and the ask on the peer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederatedObligation {
    pub local_ask_message_id: MessageId,
    pub peer_id: PeerId,
    pub direction: FederationDirection,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_ask_message_id: Option<MessageId>,
    pub remote_counterparty_name: String,
    pub peer_idempotency_key: String,
}

/// One queued peer delivery, with everything needed to build its peer RPC.
#[derive(Debug, Clone)]
pub struct PeerDeliveryJob {
    pub delivery_id: DeliveryId,
    pub message_id: MessageId,
    pub kind: MessageKind,
    pub reply_to_message_id: Option<MessageId>,
    pub peer: PeerRecord,
    /// Public alias of the sending local agent, or `operator`.
    pub sender_name: String,
    /// Target agent alias on the peer (tell/ask).
    pub remote_agent_name: String,
    pub body: String,
    pub attempts: i64,
    /// For reply/cancel: the ask id on the peer.
    pub remote_ask_message_id: Option<MessageId>,
    /// For asks: reminder interval to forward to the owing host (`None` when disabled or non-ask).
    pub remind_after_ms: Option<i64>,
    /// For asks: whether reminders were explicitly disabled (`--no-remind`).
    pub no_remind: bool,
    pub local_host: LocalHost,
    /// Stable key so the peer can drop a duplicate of this exact delivery.
    pub idempotency_key: String,
}

/// Result of recording an inbound peer message.
#[derive(Debug, Clone)]
pub enum InboundOutcome {
    /// The same key was already processed; return the stored response.
    Replay(Value),
    /// A new message and delivery were stored.
    New {
        response: Value,
        queued: QueuedMessage,
    },
}

/// Local ask details needed to commit an inbound ask.
#[derive(Debug, Clone, Copy)]
pub struct InboundAsk<'a> {
    pub remote_ask_message_id: MessageId,
    pub remote_counterparty_name: &'a str,
}

impl Store {
    /// Load or create this host's federation identity. A supplied `label_override` replaces the stored label.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn ensure_local_host(
        &mut self,
        label_override: Option<&str>,
        default_label: &str,
    ) -> Result<LocalHost, StoreError> {
        let tx = self.conn.transaction()?;
        let host_id: Option<String> = tx
            .query_row(
                "SELECT value FROM local_meta WHERE key = 'host_id'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        let host_id = if let Some(id) = host_id {
            id
        } else {
            let id: String = tx.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
            tx.execute(
                "INSERT INTO local_meta (key, value) VALUES ('host_id', ?1)",
                params![id],
            )?;
            id
        };
        let stored_label: Option<String> = tx
            .query_row(
                "SELECT value FROM local_meta WHERE key = 'host_label'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        let label = match (label_override, stored_label) {
            (Some(label), _) => label.to_owned(),
            (None, Some(label)) => label,
            (None, None) => default_label.to_owned(),
        };
        tx.execute(
            "INSERT INTO local_meta (key, value) VALUES ('host_label', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![label],
        )?;
        tx.commit()?;
        Ok(LocalHost {
            host_id,
            host_label: label,
        })
    }

    /// Return this host's identity once [`Store::ensure_local_host`] has run.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if the identity was never created.
    pub fn local_host(&self) -> Result<LocalHost, StoreError> {
        local_host_conn(&self.conn)
    }

    /// Add or update a peer by label.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn upsert_peer(
        &mut self,
        label: &str,
        transport: PeerTransportKind,
        endpoint: &str,
        remote_socket: &str,
        source: &str,
        now_ms: i64,
    ) -> Result<PeerRecord, StoreError> {
        self.conn.execute(
            "INSERT INTO peers (label, transport, endpoint, remote_socket, source, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
             ON CONFLICT(label) DO UPDATE SET
                 transport = excluded.transport,
                 endpoint = excluded.endpoint,
                 remote_socket = excluded.remote_socket,
                 source = excluded.source,
                 updated_at_ms = excluded.updated_at_ms",
            params![label, transport, endpoint, remote_socket, source, now_ms],
        )?;
        self.get_peer_by_label(label)
    }

    /// List every configured peer.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn list_peers(&self) -> Result<Vec<PeerRecord>, StoreError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                    created_at_ms, updated_at_ms FROM peers
             WHERE label NOT LIKE '%~%' ORDER BY label ASC",
        )?;
        let rows = stmt.query_map([], map_peer)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Look up a peer by its local label.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if no peer has `label`.
    pub fn get_peer_by_label(&self, label: &str) -> Result<PeerRecord, StoreError> {
        self.conn
            .query_row(
                "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                        created_at_ms, updated_at_ms FROM peers
                 WHERE label = ?1 AND label NOT LIKE '%~%'",
                params![label],
                map_peer,
            )
            .optional()?
            .ok_or_else(|| {
                StoreError::NotFound(format!(
                    "no peer host `{label}`. Add one with `crest peer add`; see `crest peer list`"
                ))
            })
    }

    /// Look up a peer by id.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if absent.
    pub fn get_peer(&self, peer_id: PeerId) -> Result<PeerRecord, StoreError> {
        get_peer_conn(&self.conn, peer_id)
    }

    /// Identify the peer behind an inbound request: by learned host id, else by label for a peer whose host id is still unknown.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] (`unknown_peer`) when no configured peer matches, and
    /// [`StoreError::Conflict`] when a label matches a peer already bound to a different host.
    pub fn resolve_inbound_peer(
        &mut self,
        origin_host_id: &str,
        origin_label: &str,
        now_ms: i64,
    ) -> Result<PeerRecord, StoreError> {
        let by_id: Option<PeerRecord> = self
            .conn
            .query_row(
                "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                        created_at_ms, updated_at_ms FROM peers WHERE remote_host_id = ?1",
                params![origin_host_id],
                map_peer,
            )
            .optional()?;
        if let Some(peer) = by_id {
            return Ok(peer);
        }
        let by_label: Option<PeerRecord> = self
            .conn
            .query_row(
                "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                        created_at_ms, updated_at_ms FROM peers WHERE label = ?1",
                params![origin_label],
                map_peer,
            )
            .optional()?;
        match by_label {
            Some(peer) if peer.remote_host_id.is_none() => {
                self.learn_peer_host_id(peer.peer_id, origin_host_id, now_ms)?;
                self.get_peer(peer.peer_id)
            }
            Some(peer) => Err(StoreError::Conflict {
                code: "peer_host_mismatch",
                message: format!(
                    "peer `{}` is bound to another host id; remove and re-add it to trust `{origin_host_id}`",
                    peer.label
                ),
            }),
            None => Err(StoreError::NotFound(format!(
                "unknown_peer: no configured peer matches host `{origin_label}` ({origin_host_id}). Run `crest peer add` for it on this host"
            ))),
        }
    }

    /// Register or update a peer that dialed us over a bidirectional `rex forward -R` tunnel.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Conflict`] if the origin matches this host or collides with a
    /// different pinned `remote_host_id`.
    pub fn register_reverse_peer(
        &mut self,
        origin_host_id: &str,
        origin_label: &str,
        reverse_socket: &str,
        now_ms: i64,
    ) -> Result<PeerRecord, StoreError> {
        let local = self.local_host()?;
        if origin_host_id == local.host_id || origin_label == local.host_label {
            return Err(StoreError::Conflict {
                code: "invalid_peer",
                message: format!("cannot register self (`{origin_label}`) as a peer"),
            });
        }
        let by_id: Option<PeerRecord> = self
            .conn
            .query_row(
                "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                        created_at_ms, updated_at_ms FROM peers
                 WHERE remote_host_id = ?1 AND label NOT LIKE '%~%'",
                params![origin_host_id],
                map_peer,
            )
            .optional()?;
        if let Some(peer) = by_id {
            self.conn.execute(
                "UPDATE peers SET transport = 'unix_socket', endpoint = ?1, updated_at_ms = ?2
                 WHERE id = ?3",
                params![reverse_socket, now_ms, peer.peer_id],
            )?;
            return self.get_peer(peer.peer_id);
        }
        let by_label: Option<PeerRecord> = self
            .conn
            .query_row(
                "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                        created_at_ms, updated_at_ms FROM peers
                 WHERE label = ?1 AND label NOT LIKE '%~%'",
                params![origin_label],
                map_peer,
            )
            .optional()?;
        if let Some(peer) = by_label {
            if let Some(existing) = peer.remote_host_id.as_deref()
                && existing != origin_host_id
            {
                return Err(StoreError::Conflict {
                    code: "peer_host_mismatch",
                    message: format!(
                        "peer `{}` is bound to `{existing}`, refusing `{origin_host_id}`",
                        peer.label
                    ),
                });
            }
            self.conn.execute(
                "UPDATE peers SET remote_host_id = ?1, transport = 'unix_socket', endpoint = ?2,
                        updated_at_ms = ?3 WHERE id = ?4",
                params![origin_host_id, reverse_socket, now_ms, peer.peer_id],
            )?;
            return self.get_peer(peer.peer_id);
        }
        self.conn.execute(
            "INSERT INTO peers (label, remote_host_id, transport, endpoint, remote_socket, source,
                                created_at_ms, updated_at_ms)
             VALUES (?1, ?2, 'unix_socket', ?3, ?4, 'manual', ?5, ?5)",
            params![
                origin_label,
                origin_host_id,
                reverse_socket,
                reverse_socket,
                now_ms
            ],
        )?;
        self.get_peer_by_label(origin_label)
    }

    /// Record the remote host id of a peer the first time it is learned.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Conflict`] if the peer is already bound to a different host id.
    pub fn learn_peer_host_id(
        &mut self,
        peer_id: PeerId,
        host_id: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let peer = self.get_peer(peer_id)?;
        match peer.remote_host_id.as_deref() {
            Some(existing) if existing != host_id => Err(StoreError::Conflict {
                code: "peer_host_mismatch",
                message: format!(
                    "peer `{}` answered as host `{host_id}`, expected `{existing}`",
                    peer.label
                ),
            }),
            Some(_) => Ok(()),
            None => {
                self.conn.execute(
                    "UPDATE peers SET remote_host_id = ?1, updated_at_ms = ?2 WHERE id = ?3",
                    params![host_id, now_ms, peer_id],
                )?;
                Ok(())
            }
        }
    }

    /// Rename a peer locally without touching Rex or any live tunnel keyed by `PeerId`.
    ///
    /// Updates both the peer registry row and every `peer_remote` proxy agent label so
    /// existing open asks, replies, and cancels keep routing seamlessly.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if `old_label` is absent, or [`StoreError::Conflict`]
    /// if `new_label` matches this host or another active peer.
    pub fn rename_peer(
        &mut self,
        old_label: &str,
        new_label: &str,
        now_ms: i64,
    ) -> Result<PeerRecord, StoreError> {
        let peer = self.get_peer_by_label(old_label)?;
        if old_label == new_label {
            return Ok(peer);
        }
        if self
            .local_host()
            .is_ok_and(|host| host.host_label == new_label)
        {
            return Err(StoreError::Conflict {
                code: "invalid_name",
                message: format!("`{new_label}` is this host's own label"),
            });
        }
        let taken: bool = self.conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM peers
                 WHERE label = ?1 AND id != ?2 AND label NOT LIKE '%~%'
             )",
            params![new_label, peer.peer_id],
            |r| r.get(0),
        )?;
        if taken {
            return Err(StoreError::Conflict {
                code: "label_taken",
                message: format!("peer label `{new_label}` is already in use"),
            });
        }
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE peers SET label = ?1, updated_at_ms = ?2 WHERE id = ?3",
            params![new_label, now_ms, peer.peer_id],
        )?;
        tx.execute(
            "UPDATE agents
             SET public_name = ?1 || ':' || remote_agent_name,
                 home_cwd = 'peer:' || ?1
             WHERE peer_id = ?2
               AND delivery_transport = 'peer_remote'
               AND remote_agent_name IS NOT NULL",
            params![new_label, peer.peer_id],
        )?;
        let updated = get_peer_conn(&tx, peer.peer_id)?;
        tx.commit()?;
        Ok(updated)
    }

    /// Count queued or submitted `peer_federation` deliveries per peer.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn peer_queued_delivery_counts(&self) -> Result<HashMap<PeerId, i64>, StoreError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT a.peer_id, COUNT(*)
             FROM deliveries d
             JOIN agents a ON a.id = d.target_agent_id
             WHERE d.delivery_transport = 'peer_federation'
               AND d.outcome IN ('queued', 'submitted')
               AND a.peer_id IS NOT NULL
             GROUP BY a.peer_id",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, PeerId>(0)?, r.get::<_, i64>(1)?)))?;
        Ok(rows.collect::<Result<HashMap<_, _>, _>>()?)
    }

    /// Remove a peer. Refuses while asks or deliveries still depend on it.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Conflict`] (`peer_in_use`) when active work remains.
    pub fn remove_peer(&mut self, label: &str) -> Result<PeerRecord, StoreError> {
        let peer = self.get_peer_by_label(label)?;
        let in_use: bool = self.conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM federated_obligations f
                 JOIN obligations o ON o.ask_message_id = f.local_ask_message_id
                 WHERE f.peer_id = ?1 AND o.state IN ('open', 'in_progress')
             ) OR EXISTS(
                 SELECT 1 FROM deliveries d
                 JOIN agents a ON a.id = d.target_agent_id
                 WHERE a.peer_id = ?1 AND d.outcome IN ('queued', 'submitted')
             )",
            params![peer.peer_id],
            |r| r.get(0),
        )?;
        if in_use {
            return Err(StoreError::Conflict {
                code: "peer_in_use",
                message: format!(
                    "peer `{label}` still has open asks or undelivered messages; resolve or cancel them first"
                ),
            });
        }
        let tx = self.conn.transaction()?;
        tx.execute(
            "DELETE FROM peer_inbound_ledger WHERE peer_id = ?1",
            params![peer.peer_id],
        )?;
        tx.execute(
            "DELETE FROM federated_obligations WHERE peer_id = ?1",
            params![peer.peer_id],
        )?;
        // Proxy agents keep their history; only the registry row goes away.
        tx.execute(
            "UPDATE agents SET archived_at_ms = COALESCE(archived_at_ms, ?2)
             WHERE peer_id = ?1 AND delivery_transport = 'peer_remote'",
            params![peer.peer_id, crate::store::Store::now_ms()],
        )?;
        let removed = tx.execute(
            "DELETE FROM peers WHERE id = ?1 AND NOT EXISTS (SELECT 1 FROM agents WHERE peer_id = ?1)",
            params![peer.peer_id],
        )?;
        if removed == 0 {
            // Referenced by archived proxy agents: keep the row but make it unusable.
            tx.execute(
                "UPDATE peers SET label = label || '~' || id, remote_host_id = NULL WHERE id = ?1",
                params![peer.peer_id],
            )?;
        }
        tx.commit()?;
        Ok(peer)
    }

    /// Return the proxy agent standing in for `remote_name` on `peer`, creating it if needed.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn ensure_peer_agent(
        &mut self,
        peer: &PeerRecord,
        remote_name: &str,
        now_ms: i64,
    ) -> Result<AgentRecord, StoreError> {
        let tx = self.conn.transaction()?;
        let rec = ensure_peer_agent_tx(&tx, peer, remote_name, now_ms)?;
        tx.commit()?;
        Ok(rec)
    }

    /// Resolve the federated link for a local ask, if the ask crosses hosts.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn federated_obligation(
        &self,
        local_ask: MessageId,
    ) -> Result<Option<FederatedObligation>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT local_ask_message_id, peer_id, direction, remote_ask_message_id,
                        remote_counterparty_name, peer_idempotency_key
                 FROM federated_obligations WHERE local_ask_message_id = ?1",
                params![local_ask],
                map_federated,
            )
            .optional()?)
    }

    /// Find the local ask paired with `remote_ask` on `peer` for the given local direction.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn federated_obligation_by_remote(
        &self,
        peer_id: PeerId,
        direction: FederationDirection,
        remote_ask: MessageId,
    ) -> Result<Option<FederatedObligation>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT local_ask_message_id, peer_id, direction, remote_ask_message_id,
                        remote_counterparty_name, peer_idempotency_key
                 FROM federated_obligations
                 WHERE peer_id = ?1 AND direction = ?2 AND remote_ask_message_id = ?3",
                params![peer_id, direction, remote_ask],
                map_federated,
            )
            .optional()?)
    }

    /// Persist an outbound `tell`/`ask`/reply/cancel destined for a proxy agent.
    ///
    /// Stores the message and its `peer_federation` delivery, and for an ask also the
    /// paired obligation link, in one transaction.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on validation or SQLite failure.
    pub fn create_outbound_peer_message<F>(
        &mut self,
        spec: NewMessageSpec<'_>,
        reply_sender: Option<(&AgentRecord, &str)>,
        render_envelope: F,
    ) -> Result<QueuedMessage, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let peer_id = spec.recipient.peer_id_or_err()?;
        let remote_name =
            spec.recipient
                .remote_agent_name
                .clone()
                .ok_or_else(|| StoreError::Conflict {
                    code: "peer_agent_invalid",
                    message: "proxy agent has no remote name".into(),
                })?;
        let tx = self.conn.transaction()?;
        let queued =
            insert_message_and_delivery_in_tx(&tx, spec, spec.now_ms, None, None, render_envelope)?;
        if let Some((sender, source)) = reply_sender {
            crate::store::record_reply_sender(&tx, queued.message_id, sender, source)?;
        }
        if spec.kind == MessageKind::Ask {
            // Keep `remind_interval_ms` so `claim_peer_delivery` forwards the caller's
            // reminder policy to the owing host, while disabling origin-side reminders.
            tx.execute(
                "UPDATE obligations
                 SET reminders_disabled = 1, next_reminder_at_ms = NULL
                 WHERE ask_message_id = ?1",
                params![queued.message_id],
            )?;
            let host = local_host_tx(&tx)?;
            tx.execute(
                "INSERT INTO federated_obligations (
                     local_ask_message_id, peer_id, direction, remote_ask_message_id,
                     remote_counterparty_name, peer_idempotency_key, created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, 'outbound', NULL, ?3, ?4, ?5, ?5)",
                params![
                    queued.message_id,
                    peer_id,
                    remote_name,
                    outbound_key(&host.host_id, queued.message_id),
                    spec.now_ms
                ],
            )?;
        }
        tx.commit()?;
        Ok(queued)
    }

    /// Record an inbound `tell` from `sender` (a proxy agent) for a local `recipient`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure or if the recipient cannot be addressed.
    pub fn record_inbound_tell<F>(
        &mut self,
        peer: &PeerRecord,
        key: &str,
        spec: NewMessageSpec<'_>,
        render_envelope: F,
    ) -> Result<InboundOutcome, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        self.record_inbound(peer, "peer.tell", key, spec, None, None, render_envelope)
    }

    /// Record an inbound `ask`, linking the new local ask to the peer's ask.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure or if the recipient cannot be addressed.
    pub fn record_inbound_ask<F>(
        &mut self,
        peer: &PeerRecord,
        key: &str,
        spec: NewMessageSpec<'_>,
        ask: InboundAsk<'_>,
        render_envelope: F,
    ) -> Result<InboundOutcome, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        self.record_inbound(
            peer,
            "peer.ask",
            key,
            spec,
            Some(ask),
            None,
            render_envelope,
        )
    }

    /// Record an inbound reply (`progress` or `final`) to one of our outbound asks.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn record_inbound_reply<F>(
        &mut self,
        peer: &PeerRecord,
        key: &str,
        spec: NewMessageSpec<'_>,
        sender_proxy: &AgentRecord,
        render_envelope: F,
    ) -> Result<InboundOutcome, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        self.record_inbound(
            peer,
            "peer.reply",
            key,
            spec,
            None,
            Some(sender_proxy),
            render_envelope,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_inbound<F>(
        &mut self,
        peer: &PeerRecord,
        method: &str,
        key: &str,
        spec: NewMessageSpec<'_>,
        ask: Option<InboundAsk<'_>>,
        reply_sender: Option<&AgentRecord>,
        render_envelope: F,
    ) -> Result<InboundOutcome, StoreError>
    where
        F: FnOnce(MessageId) -> Result<String, String>,
    {
        let tx = self.conn.transaction()?;
        if let Some(stored) = ledger_lookup_tx(&tx, peer.peer_id, method, key)? {
            return Ok(InboundOutcome::Replay(stored));
        }
        let queued =
            insert_message_and_delivery_in_tx(&tx, spec, spec.now_ms, None, None, render_envelope)?;
        if let Some(sender) = reply_sender {
            // Leave `sender_source` NULL (migration 006 only allows local sources);
            // still snapshot the proxied peer name for `ask-info`.
            tx.execute(
                "UPDATE messages SET sender_public_name = ?1 WHERE id = ?2",
                params![sender.public_name, queued.message_id],
            )?;
        }
        if let Some(ask) = ask {
            tx.execute(
                "INSERT INTO federated_obligations (
                     local_ask_message_id, peer_id, direction, remote_ask_message_id,
                     remote_counterparty_name, peer_idempotency_key, created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, 'inbound', ?3, ?4, ?5, ?6, ?6)",
                params![
                    queued.message_id,
                    peer.peer_id,
                    ask.remote_ask_message_id,
                    ask.remote_counterparty_name,
                    key,
                    spec.now_ms
                ],
            )?;
        }
        let response = json!({
            "remote_message_id": queued.message_id,
            "remote_ask_message_id": if spec.kind == MessageKind::Ask { Some(queued.message_id) } else { None },
            "delivery_id": queued.delivery_id,
            "outcome": "queued",
        });
        ledger_store_tx(&tx, peer.peer_id, method, key, &response, spec.now_ms)?;
        tx.commit()?;
        Ok(InboundOutcome::New { response, queued })
    }

    /// Replay lookup used by handlers that cannot store their outcome atomically (cancel).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn peer_ledger_lookup(
        &self,
        peer_id: PeerId,
        method: &str,
        key: &str,
    ) -> Result<Option<Value>, StoreError> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT response_json FROM peer_inbound_ledger
                 WHERE peer_id = ?1 AND method = ?2 AND idempotency_key = ?3",
                params![peer_id, method, key],
                |r| r.get(0),
            )
            .optional()?;
        Ok(raw.and_then(|s| serde_json::from_str(&s).ok()))
    }

    /// Store the response for an already-applied inbound request.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn peer_ledger_store(
        &mut self,
        peer_id: PeerId,
        method: &str,
        key: &str,
        response: &Value,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        ledger_store_tx(&tx, peer_id, method, key, response, now_ms)?;
        tx.commit()?;
        Ok(())
    }

    /// Queued peer deliveries that are due, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn due_peer_deliveries(
        &self,
        now_ms: i64,
    ) -> Result<Vec<(DeliveryId, PeerId)>, StoreError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT d.id, a.peer_id
             FROM deliveries d
             JOIN agents a ON a.id = d.target_agent_id
             WHERE d.outcome = 'queued'
               AND d.delivery_transport = 'peer_federation'
               AND d.scheduled_at_ms <= ?1
               AND COALESCE(d.peer_next_attempt_at_ms, 0) <= ?1
             ORDER BY d.id ASC",
        )?;
        let rows = stmt.query_map(params![now_ms], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Claim a queued peer delivery (`queued` -> `submitted`) and load its RPC inputs.
    ///
    /// Returns `None` when the delivery is no longer queued, or must wait (a cancel
    /// or reply whose peer-side ask id is not known yet stays queued).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn claim_peer_delivery(
        &mut self,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<Option<PeerDeliveryJob>, StoreError> {
        type ClaimRow = (
            MessageId,
            MessageKind,
            Option<MessageId>,
            Option<AgentId>,
            String,
            AgentId,
            i64,
        );
        let tx = self.conn.transaction()?;
        let row: Option<ClaimRow> = tx
            .query_row(
                "SELECT m.id, m.kind, m.reply_to_message_id, m.sender_agent_id, m.body,
                        d.target_agent_id, d.peer_attempts
                 FROM deliveries d JOIN messages m ON m.id = d.message_id
                 WHERE d.id = ?1 AND d.outcome = 'queued' AND d.delivery_transport = 'peer_federation'",
                params![delivery_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()?;
        let Some((message_id, kind, reply_to, sender_id, body, target_id, attempts)) = row else {
            return Ok(None);
        };
        let target = load_agent_by_id_tx(&tx, target_id)?;
        let peer_id = target.peer_id_or_err()?;
        let peer = get_peer_conn(&tx, peer_id)?;
        let sender_name = match sender_id {
            Some(id) => load_agent_by_id_tx(&tx, id)?.public_name,
            None => "operator".to_owned(),
        };
        let host = local_host_tx(&tx)?;
        let remote_ask = match (kind, reply_to) {
            (
                MessageKind::ProgressReply | MessageKind::FinalReply | MessageKind::SystemCancellation,
                Some(local_ask),
            ) => tx
                .query_row(
                    "SELECT remote_ask_message_id FROM federated_obligations WHERE local_ask_message_id = ?1",
                    params![local_ask],
                    |r| r.get::<_, Option<MessageId>>(0),
                )
                .optional()?
                .flatten(),
            _ => None,
        };
        if matches!(
            kind,
            MessageKind::ProgressReply | MessageKind::FinalReply | MessageKind::SystemCancellation
        ) && remote_ask.is_none()
        {
            tx.execute(
                "UPDATE deliveries SET hold_reason = 'awaiting_remote_ask',
                        peer_next_attempt_at_ms = ?1 + 1000, updated_at_ms = ?1
                 WHERE id = ?2",
                params![now_ms, delivery_id],
            )?;
            tx.commit()?;
            return Ok(None);
        }
        let (remind_after_ms, no_remind) = load_ask_remind_policy_tx(&tx, kind, message_id)?;
        tx.execute(
            "UPDATE deliveries SET outcome = 'submitted', hold_reason = NULL, updated_at_ms = ?1
             WHERE id = ?2",
            params![now_ms, delivery_id],
        )?;
        tx.commit()?;
        Ok(Some(PeerDeliveryJob {
            delivery_id,
            message_id,
            kind,
            reply_to_message_id: reply_to,
            peer,
            sender_name,
            remote_agent_name: target.remote_agent_name.clone().unwrap_or_default(),
            body,
            attempts,
            remote_ask_message_id: remote_ask,
            remind_after_ms,
            no_remind,
            idempotency_key: outbound_key(&host.host_id, message_id),
            local_host: host,
        }))
    }

    /// Commit a peer delivery the peer accepted, advancing the local obligation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn commit_peer_delivery_accepted(
        &mut self,
        job: &PeerDeliveryJob,
        remote_ask: Option<MessageId>,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE deliveries SET outcome = 'accepted', submission_evidence = 'unchecked',
                    hold_reason = NULL, error_message = NULL, updated_at_ms = ?1
             WHERE id = ?2",
            params![now_ms, job.delivery_id],
        )?;
        if job.kind == MessageKind::Ask
            && let Some(remote) = remote_ask
        {
            tx.execute(
                "UPDATE federated_obligations SET remote_ask_message_id = ?1, updated_at_ms = ?2
                 WHERE local_ask_message_id = ?3",
                params![remote, now_ms, job.message_id],
            )?;
        }
        if job.kind != MessageKind::SystemCancellation {
            advance_obligation_on_accepted_ids_tx(
                &tx,
                job.message_id,
                job.kind,
                job.reply_to_message_id,
                now_ms,
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Put a peer delivery back in the queue after a failure that happened before any byte was sent.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn requeue_peer_delivery(
        &mut self,
        job: &PeerDeliveryJob,
        error: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let step = usize::try_from(job.attempts)
            .unwrap_or(usize::MAX)
            .min(PEER_RETRY_BACKOFF_MS.len() - 1);
        let next = now_ms.saturating_add(PEER_RETRY_BACKOFF_MS[step]);
        self.conn.execute(
            "UPDATE deliveries SET outcome = 'queued', hold_reason = 'peer_unreachable',
                    error_message = ?1, peer_attempts = peer_attempts + 1,
                    peer_next_attempt_at_ms = ?2, updated_at_ms = ?3
             WHERE id = ?4 AND outcome = 'submitted'",
            params![error, next, now_ms, job.delivery_id],
        )?;
        Ok(())
    }

    /// Mark a peer delivery the peer refused. A refused ask also cancels its local obligation.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn fail_peer_delivery(
        &mut self,
        job: &PeerDeliveryJob,
        code: &str,
        message: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE deliveries SET outcome = 'failed', hold_reason = NULL, error_message = ?1,
                    updated_at_ms = ?2 WHERE id = ?3",
            params![format!("{code}: {message}"), now_ms, job.delivery_id],
        )?;
        if job.kind == MessageKind::Ask {
            tx.execute(
                "UPDATE obligations SET state = 'cancelled',
                        cancellation_reason = ?1, reminders_disabled = 1, next_reminder_at_ms = NULL,
                        cancelled_waiting_surfaced = 0, cancelled_owing_surfaced = 1,
                        last_activity_at_ms = ?2
                 WHERE ask_message_id = ?3 AND state IN ('open', 'in_progress')",
                params![
                    format!("peer `{}` refused the ask: {code}: {message}", job.peer.label),
                    now_ms,
                    job.message_id
                ],
            )?;
        }
        tx.execute(
            "INSERT INTO operator_notices (kind, message_id, delivery_id, summary, created_at_ms)
             VALUES ('peer_delivery_failed', ?1, ?2, ?3, ?4)",
            params![
                job.message_id,
                job.delivery_id,
                format!(
                    "peer `{}` refused message {} ({code}: {message})",
                    job.peer.label, job.message_id
                ),
                now_ms
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Mark a peer delivery whose outcome is uncertain (the request may have reached the peer).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn mark_peer_delivery_unknown(
        &mut self,
        job: &PeerDeliveryJob,
        error: &str,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE deliveries SET outcome = 'unknown', submission_evidence = 'unobserved',
                    hold_reason = NULL, error_message = ?1, updated_at_ms = ?2
             WHERE id = ?3 AND outcome = 'submitted'",
            params![error, now_ms, job.delivery_id],
        )?;
        tx.execute(
            "INSERT INTO operator_notices (kind, message_id, delivery_id, summary, created_at_ms)
             VALUES ('delivery_unknown', ?1, ?2, ?3, ?4)",
            params![
                job.message_id,
                job.delivery_id,
                format!(
                    "delivery {} to peer `{}` has an unknown outcome ({error}); it will not be resent",
                    job.delivery_id, job.peer.label
                ),
                now_ms
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Whether a local ask is federated with `direction`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn federated_direction(
        &self,
        local_ask: MessageId,
    ) -> Result<Option<FederationDirection>, StoreError> {
        Ok(self.federated_obligation(local_ask)?.map(|f| f.direction))
    }

    /// Resolve the proxy agent for an inbound counterparty and load it.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn load_agent(&self, id: AgentId) -> Result<AgentRecord, StoreError> {
        load_agent_by_id(&self.conn, id)
    }
}

impl AgentRecord {
    fn peer_id_or_err(&self) -> Result<PeerId, StoreError> {
        self.peer_id.ok_or_else(|| StoreError::Conflict {
            code: "peer_agent_invalid",
            message: format!("agent `{}` is not a peer proxy", self.public_name),
        })
    }
}

/// Stable per-message idempotency key sent with each peer RPC.
#[must_use]
pub fn outbound_key(host_id: &str, message_id: MessageId) -> String {
    format!("{host_id}:{message_id}")
}

/// Public alias used locally for `remote_name` on `peer_label`.
#[must_use]
pub fn proxy_public_name(peer_label: &str, remote_name: &str) -> String {
    format!("{peer_label}:{remote_name}")
}

fn ensure_peer_agent_tx(
    tx: &Transaction<'_>,
    peer: &PeerRecord,
    remote_name: &str,
    now_ms: i64,
) -> Result<AgentRecord, StoreError> {
    let existing: Option<AgentId> = tx
        .query_row(
            "SELECT id FROM agents WHERE delivery_transport = 'peer_remote'
               AND peer_id = ?1 AND remote_agent_name = ?2",
            params![peer.peer_id, remote_name],
            |r| r.get(0),
        )
        .optional()?;
    let id = if let Some(id) = existing {
        id
    } else {
        tx.execute(
            "INSERT INTO agents (public_name, home_cwd, parent_agent_id, parentless,
                                 delivery_transport, created_at_ms, peer_id, remote_agent_name)
             VALUES (?1, ?2, NULL, 1, 'peer_remote', ?3, ?4, ?5)",
            params![
                proxy_public_name(&peer.label, remote_name),
                format!("peer:{}", peer.label),
                now_ms,
                peer.peer_id,
                remote_name
            ],
        )?;
        AgentId::new(tx.last_insert_rowid()).map_err(|err| StoreError::Conflict {
            code: "internal_id",
            message: err.to_string(),
        })?
    };
    load_agent_by_id_tx(tx, id)
}

fn local_host_conn(conn: &rusqlite::Connection) -> Result<LocalHost, StoreError> {
    let get = |key: &str| -> Result<String, StoreError> {
        conn.query_row(
            "SELECT value FROM local_meta WHERE key = ?1",
            params![key],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(format!("local host `{key}` is not initialized")))
    };
    Ok(LocalHost {
        host_id: get("host_id")?,
        host_label: get("host_label")?,
    })
}

fn local_host_tx(tx: &Transaction<'_>) -> Result<LocalHost, StoreError> {
    local_host_conn(tx)
}

fn load_ask_remind_policy_tx(
    tx: &Transaction<'_>,
    kind: MessageKind,
    message_id: MessageId,
) -> Result<(Option<i64>, bool), StoreError> {
    if kind != MessageKind::Ask {
        return Ok((None, false));
    }
    let interval: Option<i64> = tx
        .query_row(
            "SELECT remind_interval_ms FROM obligations WHERE ask_message_id = ?1",
            params![message_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    Ok((interval, interval.is_none()))
}

fn get_peer_conn(conn: &rusqlite::Connection, peer_id: PeerId) -> Result<PeerRecord, StoreError> {
    conn.query_row(
        "SELECT id, label, remote_host_id, transport, endpoint, remote_socket, source,
                created_at_ms, updated_at_ms FROM peers WHERE id = ?1",
        params![peer_id],
        map_peer,
    )
    .optional()?
    .ok_or_else(|| StoreError::NotFound(format!("peer {peer_id} not found")))
}

fn ledger_lookup_tx(
    tx: &Transaction<'_>,
    peer_id: PeerId,
    method: &str,
    key: &str,
) -> Result<Option<Value>, StoreError> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT response_json FROM peer_inbound_ledger
             WHERE peer_id = ?1 AND method = ?2 AND idempotency_key = ?3",
            params![peer_id, method, key],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.and_then(|s| serde_json::from_str(&s).ok()))
}

fn ledger_store_tx(
    tx: &Transaction<'_>,
    peer_id: PeerId,
    method: &str,
    key: &str,
    response: &Value,
    now_ms: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT OR REPLACE INTO peer_inbound_ledger
             (peer_id, method, idempotency_key, response_json, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![peer_id, method, key, response.to_string(), now_ms],
    )?;
    Ok(())
}

fn map_peer(row: &rusqlite::Row<'_>) -> rusqlite::Result<PeerRecord> {
    Ok(PeerRecord {
        peer_id: row.get(0)?,
        label: row.get(1)?,
        remote_host_id: row.get(2)?,
        transport: row.get(3)?,
        endpoint: row.get(4)?,
        remote_socket: row.get(5)?,
        source: row.get(6)?,
        created_at_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
    })
}

fn map_federated(row: &rusqlite::Row<'_>) -> rusqlite::Result<FederatedObligation> {
    Ok(FederatedObligation {
        local_ask_message_id: row.get(0)?,
        peer_id: row.get(1)?,
        direction: row.get(2)?,
        remote_ask_message_id: row.get(3)?,
        remote_counterparty_name: row.get(4)?,
        peer_idempotency_key: row.get(5)?,
    })
}

/// Ask reply mode for federated asks: pull sinks are local to one host.
#[must_use]
pub const fn federated_reply_delivery_supported(mode: ReplyDelivery) -> bool {
    matches!(mode, ReplyDelivery::Inject)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::domain::DeliveryOutcome;

    #[test]
    fn peer_crud_host_binding_and_proxy_isolation() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open");
        let host = store
            .ensure_local_host(Some("linux"), "fallback")
            .expect("host");
        assert_eq!(host.host_label, "linux");
        assert_eq!(
            store.ensure_local_host(None, "other").unwrap().host_id,
            host.host_id
        );

        let peer = store
            .upsert_peer(
                "mac",
                PeerTransportKind::UnixSocket,
                "/tmp/mac.sock",
                "~/.local/state/crest/crest.sock",
                "manual",
                100,
            )
            .expect("upsert");
        assert_eq!(store.list_peers().unwrap().len(), 1);
        store
            .learn_peer_host_id(peer.peer_id, "host-mac-1", 101)
            .expect("learn");
        let mismatch = store
            .learn_peer_host_id(peer.peer_id, "host-other", 102)
            .expect_err("mismatch");
        assert_eq!(mismatch.code(), "peer_host_mismatch");

        let proxy = store
            .ensure_peer_agent(&peer, "reviewer", 103)
            .expect("proxy");
        assert_eq!(proxy.public_name, "mac:reviewer");
        assert!(store.list_agents(false).unwrap().is_empty());
        assert!(store.list_agents(true).unwrap().is_empty());
        assert!(store.resolve_ready_by_name("reviewer").is_err());

        let removed = store.remove_peer("mac").expect("remove");
        assert_eq!(removed.label, "mac");
        assert!(store.list_peers().unwrap().is_empty());
    }

    #[test]
    fn register_reverse_peer_inserts_updates_and_rejects_mismatch() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open");
        store.ensure_local_host(Some("mac"), "mac").unwrap();

        let p1 = store
            .register_reverse_peer(
                "host-linux-1",
                "locota",
                "~/.local/state/crest/peers/locota.sock",
                100,
            )
            .expect("insert");
        assert_eq!(p1.label, "locota");
        assert_eq!(p1.transport, PeerTransportKind::UnixSocket);
        assert_eq!(p1.remote_host_id.as_deref(), Some("host-linux-1"));

        let p2 = store
            .register_reverse_peer("host-linux-1", "locota", "/tmp/updated.sock", 200)
            .expect("update");
        assert_eq!(p2.peer_id, p1.peer_id);
        assert_eq!(p2.endpoint, "/tmp/updated.sock");

        let err = store
            .register_reverse_peer("host-other", "locota", "/tmp/evil.sock", 300)
            .expect_err("mismatch");
        assert_eq!(err.code(), "peer_host_mismatch");

        assert!(
            store
                .register_reverse_peer("host-other", "mac", "/tmp/self.sock", 400)
                .is_err()
        );
    }

    #[test]
    fn recover_marks_submitted_peer_delivery_unknown() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path().join("crest.sqlite3")).expect("open");
        store.ensure_local_host(Some("linux"), "linux").unwrap();
        let peer = store
            .upsert_peer(
                "mac",
                PeerTransportKind::UnixSocket,
                "/tmp/mac.sock",
                "~/.local/state/crest/crest.sock",
                "manual",
                100,
            )
            .unwrap();
        let proxy = store.ensure_peer_agent(&peer, "reviewer", 100).unwrap();
        let queued = store
            .create_outbound_peer_message(
                NewMessageSpec {
                    kind: MessageKind::Tell,
                    sender_agent_id: None,
                    recipient: &proxy,
                    reply_to_message_id: None,
                    body: "hello",
                    remind_interval_ms: None,
                    reply_delivery: ReplyDelivery::Inject,
                    now_ms: 100,
                },
                None,
                |id| Ok(format!("<crest from=operator msg={id}>\nhello\n</crest>")),
            )
            .unwrap();
        let job = store
            .claim_peer_delivery(queued.delivery_id, 101)
            .unwrap()
            .expect("claimed");
        assert_eq!(job.delivery_id, queued.delivery_id);

        let report = store.recover(200).unwrap();
        assert_eq!(report.deliveries_marked_unknown, 1);
        let outcome: DeliveryOutcome = store
            .conn
            .query_row(
                "SELECT outcome FROM deliveries WHERE id = ?1",
                params![queued.delivery_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(outcome, DeliveryOutcome::Unknown);
    }
}

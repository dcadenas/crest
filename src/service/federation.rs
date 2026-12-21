//! Cross-host federation: addressing remote agents, outbound peer messages, and
//! inbound peer requests from other hosts' daemons.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::{Value, json};

use super::{CallerContext, CrestService, RpcRequest, ServiceError, envelope, parse_params};
use crate::domain::{
    AgentId, DeliveryId, DeliveryTransport, FederationDirection, MessageId, MessageKind, PeerId,
    PeerTransportKind, ReplyDelivery,
};
use crate::name::{parse_target_address, valid_crest_name};
use crate::store::{AgentRecord, NewMessageSpec, QueuedDelivery, StoreError};
use crate::store_peer::{
    InboundAsk, InboundOutcome, LocalHost, PeerDeliveryJob, PeerRecord, proxy_public_name,
};

/// Where a message recipient lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecipientRoute {
    /// This host. Carries the bare alias when one was given.
    Local(Option<String>),
    /// A federated peer.
    Peer { host: String, name: String },
}

/// What the daemon must do after an inbound peer request was recorded.
#[derive(Debug)]
pub enum InboundAction {
    /// Nothing to deliver (replay or notice-only).
    None,
    /// Inject into a local Rex block.
    RexInject(QueuedDelivery, String),
    /// Wake a `socket_inbox` waiter.
    SocketInbox(AgentId),
}

/// Result of handling an inbound peer request.
#[derive(Debug)]
pub struct PreparedInbound {
    pub response: Value,
    pub action: InboundAction,
}

/// Default peer socket path on the remote host.
pub const DEFAULT_REMOTE_SOCKET: &str = "~/.local/state/crest/crest.sock";

#[derive(Debug, Deserialize)]
struct Origin {
    host_id: String,
    host_label: String,
}

#[derive(Debug, Deserialize)]
struct PeerAddParams {
    label: String,
    transport: PeerTransportKind,
    endpoint: String,
    #[serde(default)]
    remote_socket: Option<String>,
    #[serde(default)]
    source: Option<String>,
}

/// Follow-up initial message queued after a remote `start --host` succeeds.
#[derive(Debug, Clone)]
pub struct RemoteStartInitial {
    pub kind: String,
    pub body: String,
    pub sender_id: Option<AgentId>,
    pub sender_name: String,
    pub reply_delivery: ReplyDelivery,
    pub remind_after_ms: Option<i64>,
    pub no_remind: bool,
}

#[derive(Debug, Deserialize)]
struct PeerRenameParams {
    label: String,
    new_label: String,
}

#[derive(Debug, Deserialize)]
struct PeerRemoveParams {
    label: String,
}

#[derive(Debug, Deserialize)]
struct PeerRegisterParams {
    origin: Origin,
    reverse_socket: String,
}

#[derive(Debug, Deserialize)]
struct InboundTell {
    origin: Origin,
    key: String,
    from: String,
    to: String,
    body: String,
}

#[derive(Debug, Deserialize)]
struct InboundAskParams {
    origin: Origin,
    key: String,
    from: String,
    to: String,
    body: String,
    remote_ask_message_id: MessageId,
    #[serde(default)]
    remind_after_ms: Option<i64>,
    #[serde(default)]
    no_remind: bool,
}

#[derive(Debug, Deserialize)]
struct InboundReplyParams {
    origin: Origin,
    key: String,
    from: String,
    ask_message_id: MessageId,
    body: String,
    #[serde(default)]
    r#final: bool,
}

#[derive(Debug, Deserialize)]
struct InboundCancelParams {
    origin: Origin,
    key: String,
    from: String,
    ask_message_id: MessageId,
    reason: String,
}

fn invalid(code: &'static str, message: impl Into<String>) -> ServiceError {
    ServiceError::Invalid {
        code,
        message: message.into(),
    }
}

impl CrestService {
    /// Load or create this host's federation identity.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn init_local_host(
        &mut self,
        label_override: Option<&str>,
        default_label: &str,
    ) -> Result<LocalHost, StoreError> {
        self.store.ensure_local_host(label_override, default_label)
    }

    /// This host's federation identity.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the identity was never initialized.
    pub fn local_host(&self) -> Result<LocalHost, StoreError> {
        self.store.local_host()
    }

    /// Decide whether a recipient lives here or on a peer.
    pub(super) fn route_recipient(
        &self,
        recipient: Option<&str>,
        recipient_id: Option<AgentId>,
        host: Option<&str>,
    ) -> Result<RecipientRoute, ServiceError> {
        let Some(raw) = recipient else {
            if host.is_some() {
                return Err(invalid(
                    "missing_target",
                    "--host needs an agent alias to address on that host",
                ));
            }
            return Ok(RecipientRoute::Local(None));
        };
        let target = parse_target_address(raw, host).map_err(|e| invalid("invalid_target", e.0))?;
        if target.host.is_some() && recipient_id.is_some() {
            return Err(invalid(
                "ambiguous_target",
                "specify either a host-qualified alias or --recipient-id, not both",
            ));
        }
        let own_label = self.store.local_host().ok().map(|h| h.host_label);
        match target.host {
            Some(host) if own_label.as_deref() != Some(host.as_str()) => Ok(RecipientRoute::Peer {
                host,
                name: target.name,
            }),
            _ => Ok(RecipientRoute::Local(Some(target.name))),
        }
    }

    /// Persist a `tell` to an agent on a peer host.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_peer_tell(
        &mut self,
        sender: Option<&AgentRecord>,
        sender_name: &str,
        host: &str,
        name: &str,
        body: &str,
        scheduled: bool,
        now_ms: i64,
    ) -> Result<(DeliveryId, Value), ServiceError> {
        if scheduled {
            return Err(invalid(
                "unsupported_federated",
                "delayed and repeating tells to another host are not supported yet",
            ));
        }
        let peer = self.store.get_peer_by_label(host)?;
        let proxy = self.store.ensure_peer_agent(&peer, name, now_ms)?;
        let queued = self.store.create_outbound_peer_message(
            NewMessageSpec {
                kind: MessageKind::Tell,
                sender_agent_id: sender.map(|a| a.agent_id),
                recipient: &proxy,
                reply_to_message_id: None,
                body,
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            None,
            |id| {
                envelope::render_tell(sender_name, &id.to_string(), body).map_err(|e| e.to_string())
            },
        )?;
        Ok((queued.delivery_id, peer_receipt(&queued, &proxy)))
    }

    /// Persist an `ask` to an agent on a peer host.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_peer_ask(
        &mut self,
        sender: &AgentRecord,
        host: &str,
        name: &str,
        body: &str,
        reply_delivery: ReplyDelivery,
        remind_after_ms: Option<i64>,
        no_remind: bool,
        now_ms: i64,
    ) -> Result<(DeliveryId, Value), ServiceError> {
        if reply_delivery != ReplyDelivery::Inject {
            return Err(invalid(
                "unsupported_federated",
                "asks to another host deliver replies by injection; --reply-delivery pull is local to one host",
            ));
        }
        let peer = self.store.get_peer_by_label(host)?;
        let proxy = self.store.ensure_peer_agent(&peer, name, now_ms)?;
        let remind_interval_ms = if no_remind {
            None
        } else {
            Some(
                remind_after_ms
                    .unwrap_or(crate::store::DEFAULT_REMIND_INTERVAL_MS)
                    .max(1),
            )
        };
        let queued = self.store.create_outbound_peer_message(
            NewMessageSpec {
                kind: MessageKind::Ask,
                sender_agent_id: Some(sender.agent_id),
                recipient: &proxy,
                reply_to_message_id: None,
                body,
                // Stored for forwarding to the owing host; `create_outbound_peer_message`
                // keeps origin-side reminders disabled.
                remind_interval_ms,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            None,
            |id| {
                envelope::render_ask(&sender.public_name, &id.to_string(), body)
                    .map_err(|e| e.to_string())
            },
        )?;
        Ok((queued.delivery_id, peer_receipt(&queued, &proxy)))
    }

    /// Persist a reply from a local agent to an ask that came from a peer.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_peer_reply(
        &mut self,
        sender: &AgentRecord,
        source: &str,
        proxy: &AgentRecord,
        ask_id: MessageId,
        is_final: bool,
        body: &str,
        now_ms: i64,
    ) -> Result<(DeliveryId, Value), ServiceError> {
        let ask_str = ask_id.to_string();
        let kind = if is_final {
            MessageKind::FinalReply
        } else {
            MessageKind::ProgressReply
        };
        let queued = self.store.create_outbound_peer_message(
            NewMessageSpec {
                kind,
                sender_agent_id: Some(sender.agent_id),
                recipient: proxy,
                reply_to_message_id: Some(ask_id),
                body,
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            Some((sender, source)),
            |id| {
                let msg = id.to_string();
                if is_final {
                    envelope::render_final(&sender.public_name, &ask_str, &msg, body)
                } else {
                    envelope::render_progress(&sender.public_name, &ask_str, &msg, body)
                }
                .map_err(|e| e.to_string())
            },
        )?;
        let updated = self.store.get_obligation(ask_id)?;
        let mut receipt = peer_receipt(&queued, proxy);
        receipt = json!({ "receipt": receipt, "obligation_state": updated.state });
        Ok((queued.delivery_id, receipt))
    }

    /// Persist the notice telling a peer that a federated ask was cancelled here.
    pub(super) fn queue_peer_cancel(
        &mut self,
        caller: &AgentRecord,
        proxy: &AgentRecord,
        ask_id: MessageId,
        reason: &str,
        now_ms: i64,
    ) -> Result<DeliveryId, ServiceError> {
        let ask_str = ask_id.to_string();
        let queued = self.store.create_outbound_peer_message(
            NewMessageSpec {
                kind: MessageKind::SystemCancellation,
                sender_agent_id: Some(caller.agent_id),
                recipient: proxy,
                reply_to_message_id: Some(ask_id),
                body: reason,
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            None,
            |_| {
                envelope::render_waiting_cancellation(&proxy.public_name, &ask_str, reason)
                    .map_err(|e| e.to_string())
            },
        )?;
        Ok(queued.delivery_id)
    }

    /// `peer_add`: register or update a peer host.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on invalid parameters or SQLite failure.
    pub fn handle_peer_add(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<PeerRecord, ServiceError> {
        let p: PeerAddParams = parse_params(params)?;
        if !valid_crest_name(&p.label) {
            return Err(invalid(
                "invalid_name",
                format!(
                    "peer label `{}` must be a Crest alias (lowercase letters, digits, - and _)",
                    p.label
                ),
            ));
        }
        if p.endpoint.trim().is_empty() {
            return Err(invalid("invalid_params", "peer endpoint is required"));
        }
        if let Ok(host) = self.store.local_host()
            && host.host_label == p.label
        {
            return Err(invalid(
                "invalid_name",
                format!("`{}` is this host's own label", p.label),
            ));
        }
        Ok(self.store.upsert_peer(
            &p.label,
            p.transport,
            p.endpoint.trim(),
            p.remote_socket.as_deref().unwrap_or(DEFAULT_REMOTE_SOCKET),
            p.source.as_deref().unwrap_or("manual"),
            now_ms,
        )?)
    }

    /// List every configured peer record.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn list_peers(&self) -> Result<Vec<PeerRecord>, StoreError> {
        self.store.list_peers()
    }

    /// Queued or submitted `peer_federation` delivery counts per peer.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn peer_queued_delivery_counts(&self) -> Result<HashMap<PeerId, i64>, StoreError> {
        self.store.peer_queued_delivery_counts()
    }

    /// `peer_list`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on SQLite failure.
    pub fn handle_peer_list(&self) -> Result<Value, ServiceError> {
        let host = self.store.local_host().ok();
        Ok(json!({
            "local": host,
            "peers": self.store.list_peers()?,
        }))
    }

    /// `peer_rename`: update a peer's local Crest label without touching Rex or its tunnel.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on invalid label, missing peer, or conflict.
    pub fn handle_peer_rename(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: PeerRenameParams = parse_params(params)?;
        if !valid_crest_name(&p.new_label) {
            return Err(invalid(
                "invalid_name",
                format!(
                    "peer label `{}` must be a Crest alias (lowercase letters, digits, - and _)",
                    p.new_label
                ),
            ));
        }
        let updated = self.store.rename_peer(&p.label, &p.new_label, now_ms)?;
        Ok(json!({ "peer": updated }))
    }

    /// `peer_remove`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if the peer is unknown or still in use.
    pub fn handle_peer_remove(&mut self, params: &Value) -> Result<PeerRecord, ServiceError> {
        let p: PeerRemoveParams = parse_params(params)?;
        Ok(self.store.remove_peer(&p.label)?)
    }

    /// Record what a peer told us about itself after `peer.hello`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the peer is bound to another host id.
    pub fn learn_peer_host(
        &mut self,
        peer: &PeerRecord,
        host_id: &str,
        now_ms: i64,
    ) -> Result<PeerRecord, StoreError> {
        self.store
            .learn_peer_host_id(peer.peer_id, host_id, now_ms)?;
        self.store.get_peer(peer.peer_id)
    }

    /// Fetch a peer by label.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if absent.
    pub fn peer_by_label(&self, label: &str) -> Result<PeerRecord, StoreError> {
        self.store.get_peer_by_label(label)
    }

    /// `peer.hello`: advertise this host's identity.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the identity is missing.
    pub fn handle_peer_hello(&self) -> Result<Value, ServiceError> {
        let host = self.store.local_host()?;
        Ok(json!({
            "host_id": host.host_id,
            "host_label": host.host_label,
            "version": env!("CARGO_PKG_VERSION"),
        }))
    }

    /// `peer.register`: register the dialing peer back over its reverse `-R` tunnel socket.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if the origin label/host is invalid or conflicts with a pinned peer.
    pub fn handle_peer_register(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<Value, ServiceError> {
        let p: PeerRegisterParams = parse_params(params)?;
        check_remote_name(&p.origin.host_label)?;
        if p.reverse_socket.trim().is_empty() {
            return Err(invalid("invalid_params", "reverse_socket is required"));
        }
        let peer = self.store.register_reverse_peer(
            &p.origin.host_id,
            &p.origin.host_label,
            p.reverse_socket.trim(),
            now_ms,
        )?;
        let local = self.store.local_host()?;
        Ok(json!({
            "host_id": local.host_id,
            "host_label": local.host_label,
            "version": env!("CARGO_PKG_VERSION"),
            "peer": peer,
        }))
    }

    /// Queued peer deliveries due now, with the peer each targets.
    #[must_use]
    pub fn due_peer_deliveries(&self, now_ms: i64) -> Vec<(DeliveryId, crate::domain::PeerId)> {
        self.store.due_peer_deliveries(now_ms).unwrap_or_default()
    }

    /// Claim a due peer delivery for sending.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite failure.
    pub fn claim_peer_delivery(
        &mut self,
        delivery_id: DeliveryId,
        now_ms: i64,
    ) -> Result<Option<PeerDeliveryJob>, StoreError> {
        self.store.claim_peer_delivery(delivery_id, now_ms)
    }

    /// Build the peer RPC that carries `job`.
    #[must_use]
    pub fn build_peer_rpc(job: &PeerDeliveryJob) -> RpcRequest {
        let origin = json!({
            "host_id": job.local_host.host_id,
            "host_label": job.local_host.host_label,
        });
        let (method, params) = match job.kind {
            MessageKind::Tell => (
                "peer.tell",
                json!({
                    "origin": origin, "key": job.idempotency_key,
                    "from": job.sender_name, "to": job.remote_agent_name, "body": job.body,
                }),
            ),
            MessageKind::Ask => (
                "peer.ask",
                json!({
                    "origin": origin, "key": job.idempotency_key,
                    "from": job.sender_name, "to": job.remote_agent_name, "body": job.body,
                    "remote_ask_message_id": job.message_id,
                    "remind_after_ms": job.remind_after_ms,
                    "no_remind": job.no_remind,
                }),
            ),
            MessageKind::ProgressReply | MessageKind::FinalReply => (
                "peer.reply",
                json!({
                    "origin": origin, "key": job.idempotency_key,
                    "from": job.sender_name, "ask_message_id": job.remote_ask_message_id,
                    "body": job.body, "final": job.kind == MessageKind::FinalReply,
                }),
            ),
            _ => (
                "peer.cancel",
                json!({
                    "origin": origin, "key": job.idempotency_key,
                    "from": job.sender_name, "ask_message_id": job.remote_ask_message_id,
                    "reason": job.body,
                }),
            ),
        };
        RpcRequest {
            method: method.to_owned(),
            idempotency_key: None,
            caller: CallerContext::default(),
            params,
        }
    }

    /// Settle a peer delivery from the peer's answer.
    pub fn finish_peer_delivery(
        &mut self,
        job: &PeerDeliveryJob,
        outcome: &Result<crate::service::RpcResponse, crate::peer::PeerCallError>,
        now_ms: i64,
    ) {
        match outcome {
            Ok(resp) if resp.ok => {
                let remote_ask = resp
                    .result
                    .as_ref()
                    .and_then(|r| r.get("remote_ask_message_id"))
                    .and_then(Value::as_i64)
                    .and_then(|id| MessageId::new(id).ok());
                let _ = self
                    .store
                    .commit_peer_delivery_accepted(job, remote_ask, now_ms);
            }
            Ok(resp) => {
                let (code, message) = resp.error.as_ref().map_or_else(
                    || {
                        (
                            "peer_error".to_owned(),
                            "peer refused the request".to_owned(),
                        )
                    },
                    |e| (e.code.clone(), e.message.clone()),
                );
                // A cancel for an ask the peer already settled has done its job.
                if job.kind == MessageKind::SystemCancellation
                    && matches!(code.as_str(), "obligation_terminal" | "not_found")
                {
                    let _ = self.store.commit_peer_delivery_accepted(job, None, now_ms);
                } else {
                    let _ = self.store.fail_peer_delivery(job, &code, &message, now_ms);
                }
            }
            // Every peer request carries a key the peer dedupes on, so a request that
            // may or may not have arrived is safe to send again.
            Err(err) => {
                let _ = self
                    .store
                    .requeue_peer_delivery(job, &err.to_string(), now_ms);
            }
        }
    }

    /// Whether `request` is an inbound peer method.
    #[must_use]
    pub fn is_peer_method(method: &str) -> bool {
        method.starts_with("peer.")
    }

    /// Handle an inbound `peer.tell`/`peer.ask`/`peer.reply`/`peer.cancel` request.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if the sender is not a configured peer or the request is invalid.
    pub fn handle_inbound_peer(
        &mut self,
        method: &str,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedInbound, ServiceError> {
        match method {
            "peer.tell" => self.inbound_tell(params, now_ms),
            "peer.ask" => self.inbound_ask(params, now_ms),
            "peer.reply" => self.inbound_reply(params, now_ms),
            other => Err(invalid(
                "unknown_method",
                format!("unknown Crest method `{other}`"),
            )),
        }
    }

    fn inbound_peer(&mut self, origin: &Origin, now_ms: i64) -> Result<PeerRecord, ServiceError> {
        Ok(self
            .store
            .resolve_inbound_peer(&origin.host_id, &origin.host_label, now_ms)?)
    }

    fn inbound_action(
        &self,
        recipient: &AgentRecord,
        delivery_id: DeliveryId,
    ) -> Result<InboundAction, ServiceError> {
        if recipient.delivery_transport == DeliveryTransport::SocketInbox {
            Ok(InboundAction::SocketInbox(recipient.agent_id))
        } else {
            let item = self.load_queued_or_err(delivery_id)?;
            Ok(InboundAction::RexInject(
                item,
                recipient.public_name.clone(),
            ))
        }
    }

    fn inbound_tell(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedInbound, ServiceError> {
        let p: InboundTell = parse_params(params)?;
        let peer = self.inbound_peer(&p.origin, now_ms)?;
        check_remote_name(&p.from)?;
        let recipient = self.store.resolve_ready_by_name(&p.to)?;
        let sender = self.store.ensure_peer_agent(&peer, &p.from, now_ms)?;
        let from = sender.public_name.clone();
        let outcome = self.store.record_inbound_tell(
            &peer,
            &p.key,
            NewMessageSpec {
                kind: MessageKind::Tell,
                sender_agent_id: Some(sender.agent_id),
                recipient: &recipient,
                reply_to_message_id: None,
                body: &p.body,
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            |id| envelope::render_tell(&from, &id.to_string(), &p.body).map_err(|e| e.to_string()),
        )?;
        self.finish_inbound(outcome, &recipient)
    }

    fn inbound_ask(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedInbound, ServiceError> {
        let p: InboundAskParams = parse_params(params)?;
        let peer = self.inbound_peer(&p.origin, now_ms)?;
        check_remote_name(&p.from)?;
        let recipient = self.store.resolve_ready_by_name(&p.to)?;
        let sender = self.store.ensure_peer_agent(&peer, &p.from, now_ms)?;
        let from = sender.public_name.clone();
        let remind = if p.no_remind {
            None
        } else {
            Some(
                p.remind_after_ms
                    .unwrap_or(crate::store::DEFAULT_REMIND_INTERVAL_MS)
                    .max(1),
            )
        };
        let outcome = self.store.record_inbound_ask(
            &peer,
            &p.key,
            NewMessageSpec {
                kind: MessageKind::Ask,
                sender_agent_id: Some(sender.agent_id),
                recipient: &recipient,
                reply_to_message_id: None,
                body: &p.body,
                remind_interval_ms: remind,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            InboundAsk {
                remote_ask_message_id: p.remote_ask_message_id,
                remote_counterparty_name: &p.from,
            },
            |id| envelope::render_ask(&from, &id.to_string(), &p.body).map_err(|e| e.to_string()),
        )?;
        self.finish_inbound(outcome, &recipient)
    }

    fn inbound_reply(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<PreparedInbound, ServiceError> {
        let p: InboundReplyParams = parse_params(params)?;
        let peer = self.inbound_peer(&p.origin, now_ms)?;
        check_remote_name(&p.from)?;
        if let Some(stored) = self
            .store
            .peer_ledger_lookup(peer.peer_id, "peer.reply", &p.key)?
        {
            return Ok(PreparedInbound {
                response: stored,
                action: InboundAction::None,
            });
        }
        let fed = self
            .store
            .federated_obligation(p.ask_message_id)?
            .filter(|f| f.direction == FederationDirection::Outbound && f.peer_id == peer.peer_id)
            .ok_or_else(|| {
                invalid(
                    "not_found",
                    format!(
                        "ask {} is not a federated ask with `{}`",
                        p.ask_message_id, peer.label
                    ),
                )
            })?;
        let proxy = self.store.ensure_peer_agent(&peer, &p.from, now_ms)?;
        let ob = self.store.get_obligation(p.ask_message_id)?;
        if ob.owing_agent_id != proxy.agent_id {
            return Err(invalid(
                "not_owing_agent",
                format!(
                    "only `{}` may reply to ask {}",
                    ob.owing_name, ob.ask_message_id
                ),
            ));
        }
        if !ob.state.is_active() {
            return Err(invalid(
                "obligation_terminal",
                format!("ask {} is already `{}`", ob.ask_message_id, ob.state),
            ));
        }
        let _ = fed;
        let recipient = self.store.resolve_by_id(ob.waiting_agent_id, true)?;
        let from = proxy.public_name.clone();
        let ask_str = p.ask_message_id.to_string();
        let kind = if p.r#final {
            MessageKind::FinalReply
        } else {
            MessageKind::ProgressReply
        };
        let outcome = self.store.record_inbound_reply(
            &peer,
            &p.key,
            NewMessageSpec {
                kind,
                sender_agent_id: Some(proxy.agent_id),
                recipient: &recipient,
                reply_to_message_id: Some(p.ask_message_id),
                body: &p.body,
                remind_interval_ms: None,
                reply_delivery: ReplyDelivery::Inject,
                now_ms,
            },
            &proxy,
            |id| {
                let msg = id.to_string();
                if p.r#final {
                    envelope::render_final(&from, &ask_str, &msg, &p.body)
                } else {
                    envelope::render_progress(&from, &ask_str, &msg, &p.body)
                }
                .map_err(|e| e.to_string())
            },
        )?;
        self.finish_inbound(outcome, &recipient)
    }

    fn finish_inbound(
        &self,
        outcome: InboundOutcome,
        recipient: &AgentRecord,
    ) -> Result<PreparedInbound, ServiceError> {
        match outcome {
            InboundOutcome::Replay(response) => Ok(PreparedInbound {
                response,
                action: InboundAction::None,
            }),
            InboundOutcome::New { response, queued } => Ok(PreparedInbound {
                action: self.inbound_action(recipient, queued.delivery_id)?,
                response,
            }),
        }
    }

    /// Translate an inbound `peer.cancel` into a local `cancel` request issued by the peer's proxy agent.
    ///
    /// Returns the replay response when the same key was already applied.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if the sender is not a configured peer or the ask is unknown.
    pub fn inbound_cancel_request(
        &mut self,
        params: &Value,
        now_ms: i64,
    ) -> Result<Result<RpcRequest, Value>, ServiceError> {
        let p: InboundCancelParams = parse_params(params)?;
        let peer = self.inbound_peer(&p.origin, now_ms)?;
        check_remote_name(&p.from)?;
        if let Some(stored) = self
            .store
            .peer_ledger_lookup(peer.peer_id, "peer.cancel", &p.key)?
        {
            return Ok(Err(stored));
        }
        let fed = self
            .store
            .federated_obligation(p.ask_message_id)?
            .filter(|f| f.peer_id == peer.peer_id)
            .ok_or_else(|| {
                invalid(
                    "not_found",
                    format!(
                        "ask {} is not a federated ask with `{}`",
                        p.ask_message_id, peer.label
                    ),
                )
            })?;
        let proxy = self
            .store
            .ensure_peer_agent(&peer, &fed.remote_counterparty_name, now_ms)?;
        Ok(Ok(RpcRequest {
            method: "cancel".to_owned(),
            idempotency_key: None,
            caller: CallerContext {
                sender_id: Some(proxy.agent_id),
                ..CallerContext::default()
            },
            params: json!({
                "ask_id": p.ask_message_id,
                "reason": p.reason,
                "_peer_key": p.key,
                "_peer_id": peer.peer_id,
            }),
        }))
    }

    /// Remember that an inbound cancel with `key` was applied.
    pub fn record_inbound_cancel(
        &mut self,
        peer_id: crate::domain::PeerId,
        key: &str,
        response: &Value,
        now_ms: i64,
    ) {
        let _ = self
            .store
            .peer_ledger_store(peer_id, "peer.cancel", key, response, now_ms);
    }

    /// The proxy agent standing in for a remote counterparty, when `agent` is one.
    pub(super) fn is_peer_proxy(agent: &AgentRecord) -> bool {
        agent.delivery_transport == DeliveryTransport::PeerRemote
    }

    /// Display name of a proxied remote agent.
    #[must_use]
    pub fn proxy_name(peer_label: &str, remote_name: &str) -> String {
        proxy_public_name(peer_label, remote_name)
    }

    /// Resolve a remote peer for `who --host`, or return `Ok(None)` for the local host.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] if the host is not a valid/known peer.
    pub fn remote_who_target(
        &self,
        params: &Value,
    ) -> Result<Option<(PeerRecord, Value)>, ServiceError> {
        let Some(host) = params.get("host").and_then(Value::as_str) else {
            return Ok(None);
        };
        if !valid_crest_name(host) {
            return Err(invalid(
                "invalid_target",
                format!("invalid host label `{host}`"),
            ));
        }
        if self.store.local_host().is_ok_and(|h| h.host_label == host) {
            return Ok(None);
        }
        let peer = self.store.get_peer_by_label(host)?;
        let mut forwarded = params.clone();
        if let Value::Object(ref mut map) = forwarded {
            map.remove("host");
        }
        Ok(Some((peer, forwarded)))
    }

    /// Prepare a `start --host` forwarded to a peer, returning `Ok(None)` for the local host.
    ///
    /// Strips any initial `--tell`/`--ask` fields so the remote host only spawns the agent;
    /// once the remote `start` returns the launched `public_name`, the caller finishes step 2
    /// via [`Self::finish_remote_start_initial`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on unknown peer or missing/invalid sender for `--ask`.
    pub fn prepare_remote_start(
        &self,
        caller: &CallerContext,
        params: &Value,
    ) -> Result<Option<(PeerRecord, Value, Option<RemoteStartInitial>)>, ServiceError> {
        let Some(host) = params.get("host").and_then(Value::as_str) else {
            return Ok(None);
        };
        if !valid_crest_name(host) {
            return Err(invalid(
                "invalid_target",
                format!("invalid host label `{host}`"),
            ));
        }
        if self.store.local_host().is_ok_and(|h| h.host_label == host) {
            return Ok(None);
        }
        let peer = self.store.get_peer_by_label(host)?;
        let mut forwarded = params.clone();
        let mut initial = None;
        if let Value::Object(ref mut map) = forwarded {
            map.remove("host");
            map.remove("parent_id");
            map.insert("parentless".into(), Value::Bool(true));
            let kind = map
                .remove("initial_kind")
                .and_then(|v| v.as_str().map(str::to_owned));
            let body = map
                .remove("initial_body")
                .and_then(|v| v.as_str().map(str::to_owned));
            let from_op = map
                .remove("from_operator")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let reply_delivery = map
                .remove("reply_delivery")
                .and_then(|v| serde_json::from_value::<ReplyDelivery>(v).ok())
                .unwrap_or(ReplyDelivery::Inject);
            let remind_after_ms = map.remove("remind_after_ms").and_then(|v| v.as_i64());
            let no_remind = map
                .remove("no_remind")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            map.remove("settle_ms");
            if let (Some(kind), Some(body)) = (kind, body) {
                match kind.as_str() {
                    "ask" => {
                        if from_op {
                            return Err(invalid(
                                "sender_required",
                                "start --host --ask cannot use --from-operator",
                            ));
                        }
                        if reply_delivery != ReplyDelivery::Inject {
                            return Err(invalid(
                                "unsupported_federated",
                                "asks to another host deliver replies by injection; --reply-delivery pull is local to one host",
                            ));
                        }
                        let sender = self.resolve_required_caller(caller)?;
                        initial = Some(RemoteStartInitial {
                            kind,
                            body,
                            sender_id: Some(sender.agent_id),
                            sender_name: sender.public_name,
                            reply_delivery,
                            remind_after_ms,
                            no_remind,
                        });
                    }
                    "tell" => {
                        let sender = if from_op {
                            None
                        } else {
                            self.resolve_optional_caller(caller)?
                        };
                        let sender_name = sender
                            .as_ref()
                            .map_or_else(|| "operator".to_owned(), |a| a.public_name.clone());
                        initial = Some(RemoteStartInitial {
                            kind,
                            body,
                            sender_id: sender.map(|a| a.agent_id),
                            sender_name,
                            reply_delivery: ReplyDelivery::Inject,
                            remind_after_ms: None,
                            no_remind: false,
                        });
                    }
                    other => {
                        return Err(invalid(
                            "invalid_params",
                            format!("invalid initial_kind `{other}`"),
                        ));
                    }
                }
            }
        }
        Ok(Some((peer, forwarded, initial)))
    }

    /// Queue the follow-up federated `tell`/`ask` after a remote `start --host` succeeded.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceError`] on persistence or validation error.
    pub fn finish_remote_start_initial(
        &mut self,
        host: &str,
        remote_name: &str,
        initial: &RemoteStartInitial,
        now_ms: i64,
    ) -> Result<(DeliveryId, Value), ServiceError> {
        let sender = match initial.sender_id {
            Some(id) => Some(self.store.resolve_by_id(id, false)?),
            None => None,
        };
        if initial.kind == "ask" {
            let sender =
                sender.ok_or_else(|| invalid("sender_required", "ask requires an agent sender"))?;
            self.prepare_peer_ask(
                &sender,
                host,
                remote_name,
                &initial.body,
                initial.reply_delivery,
                initial.remind_after_ms,
                initial.no_remind,
                now_ms,
            )
        } else {
            self.prepare_peer_tell(
                sender.as_ref(),
                &initial.sender_name,
                host,
                remote_name,
                &initial.body,
                false,
                now_ms,
            )
        }
    }
}

fn check_remote_name(name: &str) -> Result<(), ServiceError> {
    if valid_crest_name(name) {
        Ok(())
    } else {
        Err(invalid(
            "invalid_name",
            format!("`{name}` is not a valid agent alias"),
        ))
    }
}

fn peer_receipt(queued: &crate::store::QueuedMessage, proxy: &AgentRecord) -> Value {
    json!({
        "message_id": queued.message_id,
        "delivery_id": queued.delivery_id,
        "recipient": proxy.public_name,
        "recipient_agent_id": proxy.agent_id,
        "delivery_transport": "peer_federation",
        "outcome": "queued",
    })
}

//! Core domain identifiers and state enums for Crest.

use std::fmt;
use std::num::NonZeroI64;
use std::str::FromStr;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// Error returned when parsing a Crest domain identifier or enum fails.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum DomainError {
    /// Domain IDs must be strictly positive 64-bit decimal integers.
    #[error("invalid {kind} id `{raw}`: expected positive decimal integer")]
    InvalidId {
        /// Identifier type name.
        kind: &'static str,
        /// Unparsed raw input.
        raw: String,
    },
    /// Unrecognized database or wire enum value.
    #[error("invalid {kind} value `{raw}`")]
    InvalidEnum {
        /// Enum type name.
        kind: &'static str,
        /// Unparsed string value.
        raw: String,
    },
}

macro_rules! define_id {
    ($name:ident, $label:literal) => {
        /// Positive decimal integer identifier.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(NonZeroI64);

        impl $name {
            /// Construct an ID from a positive `i64`.
            ///
            /// # Errors
            ///
            /// Returns [`DomainError::InvalidId`] if `value <= 0`.
            pub fn new(value: i64) -> Result<Self, DomainError> {
                NonZeroI64::new(value)
                    .filter(|nz| nz.get() > 0)
                    .map(Self)
                    .ok_or_else(|| DomainError::InvalidId {
                        kind: $label,
                        raw: value.to_string(),
                    })
            }

            /// Return the underlying positive `i64`.
            #[must_use]
            pub const fn get(self) -> i64 {
                self.0.get()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}", self.0.get())
            }
        }

        impl FromStr for $name {
            type Err = DomainError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                let trimmed = s.trim();
                if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(DomainError::InvalidId {
                        kind: $label,
                        raw: s.to_string(),
                    });
                }
                let value = trimmed.parse::<i64>().map_err(|_| DomainError::InvalidId {
                    kind: $label,
                    raw: s.to_string(),
                })?;
                Self::new(value)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_i64(self.0.get())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = i64::deserialize(deserializer)?;
                Self::new(value).map_err(serde::de::Error::custom)
            }
        }

        impl ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
                Ok(ToSqlOutput::from(self.0.get()))
            }
        }

        impl FromSql for $name {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                let raw = value.as_i64()?;
                Self::new(raw).map_err(|err| FromSqlError::Other(Box::new(err)))
            }
        }
    };
}

define_id!(AgentId, "agent");
define_id!(IncarnationId, "incarnation");
define_id!(OperationId, "operation");
define_id!(MessageId, "message");
define_id!(DeliveryId, "delivery");
define_id!(NoticeId, "notice");
define_id!(ScheduleId, "schedule");
define_id!(RenewId, "renew");
define_id!(ClearId, "clear");
define_id!(LeaseId, "lease");
define_id!(PeerId, "peer");

macro_rules! define_enum {
    ($name:ident, $label:literal, { $($variant:ident => $wire:literal),+ $(,)? }) => {
        impl $name {
            /// Return the canonical lowercase `snake_case` representation.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire,)+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = DomainError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s {
                    $($wire => Ok(Self::$variant),)+
                    _ => Err(DomainError::InvalidEnum {
                        kind: $label,
                        raw: s.to_string(),
                    }),
                }
            }
        }

        impl ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
                Ok(ToSqlOutput::from(self.as_str()))
            }
        }

        impl FromSql for $name {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                let raw = value.as_str()?;
                Self::from_str(raw).map_err(|err| FromSqlError::Other(Box::new(err)))
            }
        }
    };
}

/// Lifecycle state of an agent incarnation anchored to a Rex block seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncarnationState {
    Starting,
    Ready,
    Retiring,
    Retired,
    Lost,
    Superseded,
    Failed,
    Unknown,
}

define_enum!(IncarnationState, "incarnation_state", {
    Starting => "starting",
    Ready => "ready",
    Retiring => "retiring",
    Retired => "retired",
    Lost => "lost",
    Superseded => "superseded",
    Failed => "failed",
    Unknown => "unknown",
});

impl IncarnationState {
    /// Return whether this incarnation state holds a live seat/alias claim.
    #[must_use]
    pub const fn is_live(self) -> bool {
        matches!(self, Self::Starting | Self::Ready | Self::Retiring)
    }

    /// Return whether a prior incarnation in this state can be continued onto a live seat.
    #[must_use]
    pub const fn is_continuable(self) -> bool {
        matches!(self, Self::Lost | Self::Unknown | Self::Failed)
    }
}

/// Outcome of a durable coordination operation (`start`, `adopt`, `retire`, `rename`, `handoff`, `prompt`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationOutcome {
    Declared,
    Submitted,
    Accepted,
    Succeeded,
    Rejected,
    Failed,
    Superseded,
    Unknown,
}

define_enum!(OperationOutcome, "operation_outcome", {
    Declared => "declared",
    Submitted => "submitted",
    Accepted => "accepted",
    Succeeded => "succeeded",
    Rejected => "rejected",
    Failed => "failed",
    Superseded => "superseded",
    Unknown => "unknown",
});

/// Delivery transport fixed at logical-agent creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryTransport {
    RexPrompt,
    SocketInbox,
    /// Proxy for an agent that lives on a federated peer host.
    PeerRemote,
}

define_enum!(DeliveryTransport, "delivery_transport", {
    RexPrompt => "rex_prompt",
    SocketInbox => "socket_inbox",
    PeerRemote => "peer_remote",
});

/// Per-delivery transport path recorded on each `deliveries` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryRowTransport {
    RexPrompt,
    SocketInbox,
    AskPull,
    PeerFederation,
}

define_enum!(DeliveryRowTransport, "delivery_row_transport", {
    RexPrompt => "rex_prompt",
    SocketInbox => "socket_inbox",
    AskPull => "ask_pull",
    PeerFederation => "peer_federation",
});

/// How a federation peer's `crestd` is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerTransportKind {
    /// Tunnel the peer's Crest socket through `rex forward`.
    RexForward,
    /// Connect directly to a local Unix socket path (tests, manual forwards).
    UnixSocket,
}

define_enum!(PeerTransportKind, "peer_transport", {
    RexForward => "rex_forward",
    UnixSocket => "unix_socket",
});

/// Which side of a federated ask this host holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FederationDirection {
    /// The local agent asked a remote agent.
    Outbound,
    /// A remote agent asked a local agent.
    Inbound,
}

define_enum!(FederationDirection, "federation_direction", {
    Outbound => "outbound",
    Inbound => "inbound",
});

/// Ask reply delivery mode chosen by the waiting agent at ask creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ReplyDelivery {
    #[default]
    Inject,
    Pull,
}

define_enum!(ReplyDelivery, "reply_delivery", {
    Inject => "inject",
    Pull => "pull",
});

/// Placement mode for spawning a new Rex terminal block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PlacementMode {
    #[default]
    Split,
    Window,
    Detached,
}

define_enum!(PlacementMode, "placement_mode", {
    Split => "split",
    Window => "window",
    Detached => "detached",
});

/// Split orientation in Rex `session.new_split`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SplitDirection {
    #[default]
    Horizontal,
    Vertical,
}

define_enum!(SplitDirection, "split_direction", {
    Horizontal => "horizontal",
    Vertical => "vertical",
});

/// Which side of the anchor a Rex split places the new block on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SplitSide {
    Before,
    #[default]
    After,
}

define_enum!(SplitSide, "split_side", {
    Before => "before",
    After => "after",
});

/// Outcome of a single message delivery attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOutcome {
    Queued,
    Submitted,
    Accepted,
    Failed,
    Unknown,
    Cancelled,
}

define_enum!(DeliveryOutcome, "delivery_outcome", {
    Queued => "queued",
    Submitted => "submitted",
    Accepted => "accepted",
    Failed => "failed",
    Unknown => "unknown",
    Cancelled => "cancelled",
});

/// Kind of repeating schedule in `schedules`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    Tell,
    Renew,
}

define_enum!(ScheduleKind, "schedule_kind", {
    Tell => "tell",
    Renew => "renew",
});

/// Clock mode driving a repeating schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleClock {
    Wall,
    Active,
}

define_enum!(ScheduleClock, "schedule_clock", {
    Wall => "wall",
    Active => "active",
});

/// Lifecycle state of a repeating schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleState {
    Active,
    Cancelled,
    Terminated,
}

define_enum!(ScheduleState, "schedule_state", {
    Active => "active",
    Cancelled => "cancelled",
    Terminated => "terminated",
});

/// Outcome recorded for one cycle firing in `schedule_firings`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleFiringOutcome {
    Materialized,
    TargetUnavailable,
    Skipped,
}

define_enum!(ScheduleFiringOutcome, "schedule_firing_outcome", {
    Materialized => "materialized",
    TargetUnavailable => "target_unavailable",
    Skipped => "skipped",
});

/// When a backend rotates its native session reference during a `/clear` or `/new`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RotationTiming {
    OnClear,
    OnNextPrompt,
}

define_enum!(RotationTiming, "rotation_timing", {
    OnClear => "on_clear",
    OnNextPrompt => "on_next_prompt",
});

/// Backend clear command & session rotation contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClearProtocol {
    pub command: &'static str,
    pub rotation_timing: RotationTiming,
}

/// Return the explicit clear protocol for `backend_kind`, or `None` if unsupported.
#[must_use]
pub fn clear_protocol_for(backend_kind: &str) -> Option<ClearProtocol> {
    match backend_kind {
        "claude" => Some(ClearProtocol {
            command: "/clear",
            rotation_timing: RotationTiming::OnClear,
        }),
        "grok" | "pi" => Some(ClearProtocol {
            command: "/new",
            rotation_timing: RotationTiming::OnClear,
        }),
        // Codex 0.172 fires its `SessionStart` hook only when a turn begins, both at
        // launch and after `/clear` (measured live 2026-11-30), so the replacement
        // session is observable only with the next prompt. Treating it as `OnClear`
        // deadlocked: the clear held deliveries while waiting for a rotation that
        // needed a delivered prompt.
        "codex" | "opencode" | "agy" => Some(ClearProtocol {
            command: "/clear",
            rotation_timing: RotationTiming::OnNextPrompt,
        }),
        _ => None,
    }
}

/// Lifecycle state of a standalone `clear` operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClearState {
    Declared,
    Submitted,
    AwaitingRotation,
    Succeeded,
    Failed,
    Unknown,
}

define_enum!(ClearState, "clear_state", {
    Declared => "declared",
    Submitted => "submitted",
    AwaitingRotation => "awaiting_rotation",
    Succeeded => "succeeded",
    Failed => "failed",
    Unknown => "unknown",
});

/// Disposition if a renew prepare ask times out before receiving a final reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeoutDisposition {
    Abort,
    Proceed,
}

define_enum!(TimeoutDisposition, "timeout_disposition", {
    Abort => "abort",
    Proceed => "proceed",
});

/// Phase of a durable context `renew` cycle or policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RenewPhase {
    Scheduled,
    Preparing,
    Ready,
    Clearing,
    Injected,
    Done,
    TimedOut,
    Aborted,
    Terminated,
}

define_enum!(RenewPhase, "renew_phase", {
    Scheduled => "scheduled",
    Preparing => "preparing",
    Ready => "ready",
    Clearing => "clearing",
    Injected => "injected",
    Done => "done",
    TimedOut => "timed_out",
    Aborted => "aborted",
    Terminated => "terminated",
});

impl RenewPhase {
    /// Return whether this renew phase is terminal (`done`, `aborted`, or `terminated`).
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Aborted | Self::Terminated)
    }

    /// Return whether a clear/inject cycle is actively executing (`Preparing..TimedOut`).
    #[must_use]
    pub const fn is_in_flight(self) -> bool {
        matches!(
            self,
            Self::Preparing | Self::Ready | Self::Clearing | Self::Injected | Self::TimedOut
        )
    }
}

/// Post-injection Rex OSC 7501 observation status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionEvidence {
    Unchecked,
    Observed,
    Stalled,
    Unobserved,
}

define_enum!(SubmissionEvidence, "submission_evidence", {
    Unchecked => "unchecked",
    Observed => "observed",
    Stalled => "stalled",
    Unobserved => "unobserved",
});

/// State of an ask reply obligation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObligationState {
    Open,
    InProgress,
    Resolved,
    Cancelled,
    Orphaned,
}

define_enum!(ObligationState, "obligation_state", {
    Open => "open",
    InProgress => "in_progress",
    Resolved => "resolved",
    Cancelled => "cancelled",
    Orphaned => "orphaned",
});

impl ObligationState {
    /// Return whether the obligation is still active (non-terminal).
    #[must_use]
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Open | Self::InProgress)
    }
}

/// Kind of coordination message recorded in SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    Tell,
    Ask,
    ProgressReply,
    FinalReply,
    Reminder,
    SystemCancellation,
}

define_enum!(MessageKind, "message_kind", {
    Tell => "tell",
    Ask => "ask",
    ProgressReply => "progress_reply",
    FinalReply => "final_reply",
    Reminder => "reminder",
    SystemCancellation => "system_cancellation",
});

/// Observed OSC 7501 program status reported by Rex.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OscState {
    #[default]
    Idle,
    Working,
    Blocked,
    Done,
    Error,
}

impl OscState {
    /// Unknown status is not evidence that the program is idle.
    #[must_use]
    pub fn from_rex(raw: &str) -> Option<Self> {
        match raw {
            "idle" => Some(Self::Idle),
            "working" => Some(Self::Working),
            "blocked" => Some(Self::Blocked),
            "done" => Some(Self::Done),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// Reason a Rex program is `blocked` in OSC 7501.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OscBlockedKind {
    Permission,
    Question,
    Auth,
}

impl OscBlockedKind {
    /// Parse an optional OSC 7501 `kind` field, ignoring unknown values per Rex schema.
    #[must_use]
    pub fn from_rex(raw: Option<&str>) -> Option<Self> {
        match raw {
            Some("permission") => Some(Self::Permission),
            Some("question") => Some(Self::Question),
            Some("auth") => Some(Self::Auth),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_reject_zero_negatives_and_uuids() {
        assert!(AgentId::new(0).is_err());
        assert!(AgentId::new(-7).is_err());
        assert!(AgentId::new(1).is_ok());

        assert!("0".parse::<MessageId>().is_err());
        assert!("-1".parse::<MessageId>().is_err());
        assert!(
            "550e8400-e29b-41d4-a716-446655440000"
                .parse::<MessageId>()
                .is_err()
        );
        assert_eq!("42".parse::<MessageId>().expect("valid").get(), 42);
    }

    #[test]
    fn json_deserialization_rejects_non_positive_ids() {
        assert!(serde_json::from_str::<AgentId>("0").is_err());
        assert!(serde_json::from_str::<AgentId>("-3").is_err());
        assert!(serde_json::from_str::<AgentId>("\"abc\"").is_err());
        assert_eq!(
            serde_json::from_str::<AgentId>("9").expect("valid").get(),
            9
        );
    }

    #[test]
    fn clear_protocols_match_observed_rotation() {
        let timing = |b: &str| clear_protocol_for(b).expect("supported").rotation_timing;
        assert_eq!(timing("claude"), RotationTiming::OnClear);
        assert_eq!(timing("pi"), RotationTiming::OnClear);
        // Codex reports the replacement session only when the next turn begins.
        assert_eq!(timing("codex"), RotationTiming::OnNextPrompt);
        assert_eq!(timing("opencode"), RotationTiming::OnNextPrompt);
        assert_eq!(timing("agy"), RotationTiming::OnNextPrompt);
        assert!(clear_protocol_for("bash").is_none());
    }
}

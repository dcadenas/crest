//! Coalesce invalidations from Rex. A fresh snapshot remains the only evidence
//! for adopting, moving or losing a binding. Never drive writes from an event.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::{
    OscState, RexClient, RexConnection, RexEvent, parse_event_frame, read_next_json_allow_timeout,
};
use crate::service::AutoAdoptPolicy;
use crate::wakeup::WakeupSender;

const COALESCE: Duration = Duration::from_millis(150);
const RECONNECT_MAX: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Signals {
    inventory: AtomicBool,
    deliveries: AtomicBool,
}

pub(crate) enum Refresh {
    Inventory,
    Deliveries,
}

pub(crate) struct Watch {
    dirty: Arc<Signals>,
    stop: Arc<AtomicBool>,
    reader: Option<JoinHandle<()>>,
    next: Instant,
}

impl Watch {
    pub(crate) fn start(
        client: RexClient,
        policy: AutoAdoptPolicy,
        wakeup: Option<WakeupSender>,
    ) -> Self {
        let dirty = Arc::new(Signals::default());
        let stop = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&dirty);
        let done = Arc::clone(&stop);
        let reader = thread::spawn(move || {
            let mut delay = COALESCE;
            while !done.load(Ordering::Relaxed) {
                if let Ok(mut stream) = client.connect() {
                    // There is no replay cursor across connections. Cover the
                    // subscription gap even if Rex is now completely quiet.
                    signal.inventory.store(true, Ordering::Relaxed);
                    if let Some(ref w) = wakeup {
                        w.wake();
                    }
                    if listen(&mut stream, &policy, &signal, wakeup.as_ref(), &done) {
                        delay = COALESCE;
                    }
                }
                if !done.load(Ordering::Relaxed) {
                    thread::park_timeout(delay);
                    delay = (delay * 2).min(RECONNECT_MAX);
                }
            }
        });
        Self {
            dirty,
            stop,
            reader: Some(reader),
            next: Instant::now() + COALESCE,
        }
    }

    pub(crate) fn next_refresh_at(&self) -> Option<Instant> {
        if self.dirty.inventory.load(Ordering::Relaxed)
            || self.dirty.deliveries.load(Ordering::Relaxed)
        {
            Some(self.next)
        } else {
            None
        }
    }

    pub(crate) fn take_refresh(&mut self) -> Option<Refresh> {
        if Instant::now() < self.next {
            return None;
        }
        // A successful full observation already drains the queue.
        let deliveries = self.dirty.deliveries.swap(false, Ordering::Relaxed);
        let work = if self.dirty.inventory.swap(false, Ordering::Relaxed) {
            Refresh::Inventory
        } else if deliveries {
            Refresh::Deliveries
        } else {
            return None;
        };
        self.next = Instant::now() + COALESCE;
        Some(work)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(reader) = self.reader.take() {
            reader.thread().unpark();
            let _ = reader.join();
        }
    }
}

fn listen(
    conn: &mut RexConnection,
    policy: &AutoAdoptPolicy,
    dirty: &Signals,
    wakeup: Option<&WakeupSender>,
    stop: &AtomicBool,
) -> bool {
    if conn
        .ws
        .get_mut()
        .set_read_timeout(Some(Duration::from_millis(500)))
        .is_err()
    {
        return false;
    }
    let started = Instant::now();
    let mut through = conn.response_seq;
    while !stop.load(Ordering::Relaxed) {
        let event = if let Some(e) = conn.events.pop_front() {
            e
        } else {
            match read_next_json_allow_timeout(&mut conn.ws) {
                Ok(Some(frame)) => {
                    let Some(e) = parse_event_frame(&frame) else {
                        break;
                    };
                    e
                }
                Ok(None) => continue,
                Err(_) => break,
            }
        };
        if event.seq > through {
            through = event.seq;
            if should_refresh(&event, policy) {
                dirty.inventory.store(true, Ordering::Relaxed);
                if let Some(w) = wakeup {
                    w.wake();
                }
            } else if matches!(
                event.root_status(),
                Some(OscState::Idle | OscState::Done | OscState::Working)
            ) {
                // A modal may have cleared. Only recheck due deliveries.
                // Each target still needs its own live preflight.
                dirty.deliveries.store(true, Ordering::Relaxed);
                if let Some(w) = wakeup {
                    w.wake();
                }
            }
        }
    }
    started.elapsed() >= RECONNECT_MAX
}

fn should_refresh(event: &RexEvent, policy: &AutoAdoptPolicy) -> bool {
    if event.topology_changed() {
        return true;
    }
    if event.event_type != "session_event" {
        return false;
    }
    let inner = &event.payload["event"];
    if inner["type"] != "block_event" {
        return false;
    }
    // Ordinary session traffic (including this daemon's own client events)
    // never feeds back into the reader. A process change can reveal a newly
    // launched or exec'd agent in an auto-adopted session.
    match inner["payload"]["name"].as_str() {
        Some("child_exited") => true,
        Some("process_changed" | "pwd_changed") => event.payload["session_id"]
            .as_str()
            .is_some_and(|sid| policy.allows_known_agents(sid)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_lifecycle_edges_trigger_a_rescan() {
        let policy = AutoAdoptPolicy {
            sessions: vec!["agents".into()],
            excluded_sessions: Vec::new(),
        };
        let default_policy = AutoAdoptPolicy::default();
        let excluded = AutoAdoptPolicy {
            sessions: Vec::new(),
            excluded_sessions: vec!["pilot".into()],
        };
        let check_sid = |sid: &str, kind: &str, name: &str| {
            let e = RexEvent {
                seq: 4,
                event_type: "session_event".into(),
                payload: json!({
                    "session_id": sid, "event": {"type": kind, "payload": {"name": name}}
                }),
            };
            (
                should_refresh(&e, &policy),
                should_refresh(&e, &default_policy),
                should_refresh(&e, &excluded),
            )
        };
        for kind in ["block_created", "block_closed", "session_view_changed"] {
            assert_eq!(check_sid("agents", kind, ""), (true, true, true));
        }
        assert_eq!(
            check_sid("agents", "block_event", "child_exited"),
            (true, true, true)
        );
        assert_eq!(
            check_sid("agents", "block_event", "process_changed"),
            (true, true, true)
        );
        assert_eq!(
            check_sid("pilot", "block_event", "process_changed"),
            (true, true, false)
        );
        for kind in ["client_connected", "client_disconnected", "client_joined"] {
            assert_eq!(check_sid("agents", kind, ""), (false, false, false));
        }
        for name in [
            "title_changed",
            "clipboard_written",
            "program_status_changed",
            "selection_copied",
        ] {
            assert_eq!(
                check_sid("agents", "block_event", name),
                (false, false, false)
            );
        }
    }
}

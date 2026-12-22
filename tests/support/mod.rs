#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tungstenite::Message;
use tungstenite::handshake::server::{ErrorResponse, Request, Response};

#[derive(Debug, Clone)]
pub struct FakeBlock {
    pub session_id: String,
    pub block_id: String,
    pub label: String,
    pub creator_name: String,
    pub host_id: Option<String>,
    pub host: Option<String>,
    pub cwd: String,
    pub command: Vec<String>,
    pub placement: String,
    pub window_id: String,
    pub osc_state: String,
    pub osc_kind: Option<String>,
    replies: HashMap<String, Option<Value>>,
    pub auto_work_on_enter: bool,
    pub exited: bool,
    pub pastes: Vec<String>,
    pub keys: Vec<String>,
    pub delay_ms: u64,
}

#[derive(Debug)]
struct Pause {
    entered: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

impl Pause {
    fn wait(self) {
        let _ = self.entered.send(());
        let _ = self.resume.recv_timeout(Duration::from_secs(5));
    }
}

#[derive(Debug, Default)]
pub struct FakeRexInner {
    pauses: HashMap<&'static str, Pause>,
    pub sessions: Vec<(String, String)>,
    pub generation: u64,
    pub divert: bool,
    pub launches: Vec<Value>,
    pub input_parts: Vec<Value>,
    pub blocks: HashMap<String, FakeBlock>,
    pub window_labels: HashMap<String, String>,
    pub block_order: Vec<String>,
    pub next_block_seq: u64,
    pub spawn_count: usize,
    /// Initial OSC 7501 state for spawned blocks (`None` means `idle`).
    pub spawn_osc_state: Option<String>,
    /// Optional Rex server `host_id` reported in `session.bootstrap`.
    pub host_id: Option<String>,
    client_streams: Vec<UnixStream>,
}

#[derive(Debug, Clone)]
pub struct FakeRexServer {
    pub socket_path: PathBuf,
    inner: Arc<Mutex<FakeRexInner>>,
    stop: Arc<AtomicBool>,
    handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl FakeRexServer {
    pub fn start(socket_path: &Path) -> Self {
        let _ = std::fs::remove_file(socket_path);
        let listener = UnixListener::bind(socket_path).expect("bind fake rex socket");
        listener
            .set_nonblocking(true)
            .expect("nonblocking fake rex listener");
        let inner = Arc::new(Mutex::new(FakeRexInner::default()));
        let stop = Arc::new(AtomicBool::new(false));

        let inner_bg = Arc::clone(&inner);
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut clients = Vec::new();
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if let Ok(cloned) = stream.try_clone() {
                            inner_bg.lock().unwrap().client_streams.push(cloned);
                        }
                        let c_inner = Arc::clone(&inner_bg);
                        let c_stop = Arc::clone(&stop_bg);
                        clients.push(thread::spawn(move || {
                            serve_client(stream, &c_inner, &c_stop);
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
            for h in clients {
                let _ = h.join();
            }
        });

        Self {
            socket_path: socket_path.to_path_buf(),
            inner,
            stop,
            handle: Arc::new(Mutex::new(Some(handle))),
        }
    }

    pub fn pause_once(
        &self,
        method: &'static str,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, observe) = std::sync::mpsc::channel();
        let (release, resume) = std::sync::mpsc::channel();
        self.inner
            .lock()
            .unwrap()
            .pauses
            .insert(method, Pause { entered, resume });
        (observe, release)
    }

    pub fn add_session(&self, session_id: &str, label: &str) {
        let mut g = self.inner.lock().expect("lock");
        g.sessions.push((session_id.to_string(), label.to_string()));
    }

    pub fn add_block(&self, session_id: &str, block_id: &str, label: &str, cwd: &str) {
        let mut g = self.inner.lock().expect("lock");
        let window_id = format!("window:{block_id}");
        g.window_labels
            .entry(window_id.clone())
            .or_insert_with(|| "Window 1".into());
        g.block_order.push(block_id.to_string());
        g.blocks.insert(
            block_id.to_string(),
            FakeBlock {
                session_id: session_id.to_string(),
                block_id: block_id.to_string(),
                label: label.to_string(),
                creator_name: "com.superlogical.terminal".into(),
                host_id: None,
                host: None,
                cwd: cwd.to_string(),
                command: vec!["bash".into()],
                placement: "placed".into(),
                window_id,
                osc_state: "idle".into(),
                osc_kind: None,
                replies: HashMap::new(),
                auto_work_on_enter: true,
                exited: false,
                pastes: Vec::new(),
                keys: Vec::new(),
                delay_ms: 0,
            },
        );
    }

    pub fn window_label(&self, window_id: &str) -> Option<String> {
        self.inner
            .lock()
            .expect("lock")
            .window_labels
            .get(window_id)
            .cloned()
    }

    pub fn set_window_label(&self, window_id: &str, label: &str) {
        self.inner
            .lock()
            .expect("lock")
            .window_labels
            .insert(window_id.to_string(), label.to_string());
    }

    pub fn set_server_host_id(&self, host_id: &str) {
        self.inner.lock().expect("lock").host_id = Some(host_id.to_string());
    }

    pub fn set_block_creator(&self, block_id: &str, creator_name: &str) {
        let mut g = self.inner.lock().expect("lock");
        if let Some(b) = g.blocks.get_mut(block_id) {
            b.creator_name = creator_name.to_string();
        }
    }

    pub fn set_block_remote_host(&self, block_id: &str, host_id: &str, host: Option<&str>) {
        let mut g = self.inner.lock().expect("lock");
        if let Some(b) = g.blocks.get_mut(block_id) {
            b.host_id = Some(host_id.to_string());
            b.host = host.map(ToString::to_string);
        }
    }

    pub fn set_block_command(&self, block_id: &str, command: &[&str]) {
        let mut g = self.inner.lock().expect("lock");
        if let Some(b) = g.blocks.get_mut(block_id) {
            b.command = command.iter().map(ToString::to_string).collect();
        }
    }

    pub fn set_block_window(&self, block_id: &str, window_id: &str) {
        let mut g = self.inner.lock().expect("lock");
        if let Some(blk) = g.blocks.get_mut(block_id) {
            blk.window_id = window_id.to_string();
        }
    }

    pub fn divert_launch(&self) {
        self.inner.lock().unwrap().divert = true;
    }

    pub fn restart(&self) {
        let mut g = self.inner.lock().unwrap();
        g.generation += 1;
        for stream in g.client_streams.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    pub fn transfer(&self, block: &str, session: &str) {
        session.clone_into(
            &mut self
                .inner
                .lock()
                .unwrap()
                .blocks
                .get_mut(block)
                .unwrap()
                .session_id,
        );
    }

    pub fn launches(&self) -> Vec<Value> {
        self.inner.lock().unwrap().launches.clone()
    }

    pub fn input_parts(&self) -> Vec<Value> {
        self.inner.lock().unwrap().input_parts.clone()
    }

    pub fn set_seat(&self, block_id: &str, label: &str, cwd: &str) {
        let mut g = self.inner.lock().expect("lock");
        let block = g.blocks.get_mut(block_id).unwrap();
        label.clone_into(&mut block.label);
        cwd.clone_into(&mut block.cwd);
    }

    /// Override a terminal RPC. None simulates a rejected call.
    pub fn set_reply(&self, block: &str, method: &str, result: Option<Value>) {
        let mut g = self.inner.lock().expect("lock");
        g.blocks
            .get_mut(block)
            .unwrap()
            .replies
            .insert(method.to_owned(), result);
    }

    pub fn set_block_delay(&self, block_id: &str, delay_ms: u64) {
        let mut g = self.inner.lock().expect("lock");
        if let Some(blk) = g.blocks.get_mut(block_id) {
            blk.delay_ms = delay_ms;
        }
    }

    pub fn set_spawn_osc_state(&self, state: &str) {
        self.inner.lock().expect("lock").spawn_osc_state = Some(state.to_string());
    }

    pub fn set_osc_status(
        &self,
        block_id: &str,
        state: &str,
        kind: Option<&str>,
        auto_work_on_enter: bool,
    ) {
        let mut g = self.inner.lock().expect("lock");
        if let Some(blk) = g.blocks.get_mut(block_id) {
            blk.osc_state = state.to_string();
            blk.osc_kind = kind.map(ToString::to_string);
            blk.auto_work_on_enter = auto_work_on_enter;
        }
    }

    pub fn pastes(&self, block_id: &str) -> Vec<String> {
        let g = self.inner.lock().expect("lock");
        g.blocks
            .get(block_id)
            .map_or_else(Vec::new, |b| b.pastes.clone())
    }

    pub fn keys(&self, block_id: &str) -> Vec<String> {
        let g = self.inner.lock().expect("lock");
        g.blocks
            .get(block_id)
            .map_or_else(Vec::new, |b| b.keys.clone())
    }

    pub fn block_label(&self, block_id: &str) -> Option<String> {
        let g = self.inner.lock().expect("lock");
        g.blocks.get(block_id).map(|b| b.label.clone())
    }

    pub fn block_exists(&self, block_id: &str) -> bool {
        let g = self.inner.lock().expect("lock");
        g.blocks.contains_key(block_id)
    }

    pub fn spawn_count(&self) -> usize {
        let g = self.inner.lock().expect("lock");
        g.spawn_count
    }
}

impl Drop for FakeRexServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Ok(mut guard) = self.handle.lock()
            && let Some(h) = guard.take()
        {
            let _ = h.join();
        }
    }
}

struct DispatchOutcome {
    payload: Result<Value, (&'static str, i64, String)>,
    post_event: Option<(String, String)>,
}

impl DispatchOutcome {
    const fn ok(value: Value) -> Self {
        Self {
            payload: Ok(value),
            post_event: None,
        }
    }

    const fn err(code: &'static str, status: i64, message: String) -> Self {
        Self {
            payload: Err((code, status, message)),
            post_event: None,
        }
    }
}

#[allow(clippy::result_large_err)]
fn accept_rex_ws(stream: UnixStream) -> Option<tungstenite::WebSocket<UnixStream>> {
    tungstenite::accept_hdr(stream, |req: &Request, mut resp: Response| {
        if req.uri().path() != "/api/control" {
            return Err(ErrorResponse::new(Some("invalid path".into())));
        }
        let proto_ok = req
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split(',').any(|p| p.trim() == "rex.control.v1"));
        if !proto_ok {
            return Err(ErrorResponse::new(Some("missing rex.control.v1".into())));
        }
        resp.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            "rex.control.v1".parse().expect("valid header"),
        );
        Ok(resp)
    })
    .ok()
}

fn serve_client(stream: UnixStream, inner: &Arc<Mutex<FakeRexInner>>, stop: &Arc<AtomicBool>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let Some(mut ws) = accept_rex_ws(stream) else {
        return;
    };

    let Ok(Message::Text(hello_txt)) = ws.read() else {
        return;
    };
    let Ok(hello) = serde_json::from_str::<Value>(hello_txt.as_ref()) else {
        return;
    };
    assert_eq!(hello["type"], "hello");
    let min_rev = hello["api_min_revision"].as_u64().unwrap_or(0);
    let max_rev = hello["api_revision"].as_u64().unwrap_or(0);
    assert_eq!((min_rev, max_rev), (37, 37));

    let welcome = json!({
        "type": "welcome",
        "protocol": "rex.control.v1",
        "limits": { "max_message_bytes": 16_777_216 },
        "api_revision": 37,
        "features": []
    });
    if ws.send(Message::Text(welcome.to_string().into())).is_err() {
        return;
    }

    let conn_gen = inner.lock().unwrap().generation;
    let mut event_scope_all = false;
    let mut inventory_status_remaining: usize = 0;
    let mut seq: u64 = 0;

    while !stop.load(Ordering::Relaxed) {
        if inner.lock().unwrap().generation != conn_gen {
            break;
        }
        let Ok(msg) = ws.read() else { break };
        let Message::Text(txt) = msg else { continue };
        let Ok(req) = serde_json::from_str::<Value>(txt.as_ref()) else {
            break;
        };
        if req["type"] != "request" {
            continue;
        }
        let id = req["id"].as_str().unwrap_or("0").to_string();
        let method = req["method"].as_str().unwrap_or_default();
        let outcome = dispatch_rex_method(method, &req["payload"], inner, &mut event_scope_all);

        if method == "session.list_blocks"
            && let Ok(ref ok_val) = outcome.payload
            && let Some(arr) = ok_val["blocks"].as_array()
        {
            inventory_status_remaining += arr.len();
        } else if method == "block.method" && req["payload"]["method"] == "program_status" {
            if inventory_status_remaining > 0 {
                inventory_status_remaining -= 1;
            } else {
                let pause = inner.lock().unwrap().pauses.remove("status");
                if let Some(pause) = pause {
                    pause.wait();
                }
            }
        }

        let frame = match outcome.payload {
            Ok(ok_val) => json!({ "type": "response", "id": id, "seq": seq, "payload": ok_val }),
            Err((code, status, message)) => json!({
                "type": "response",
                "id": id,
                "seq": seq,
                "error": { "code": code, "status": status, "message": message },
            }),
        };
        if ws.send(Message::Text(frame.to_string().into())).is_err() {
            break;
        }

        if let Some((sess_id, blk_id)) = outcome.post_event {
            seq += 1;
            if send_program_status_event(&mut ws, seq, &sess_id, &blk_id).is_err() {
                break;
            }
        }
    }
}

fn send_program_status_event(
    ws: &mut tungstenite::WebSocket<UnixStream>,
    seq: u64,
    sess_id: &str,
    blk_id: &str,
) -> Result<(), tungstenite::Error> {
    let ev = json!({
        "type": "event",
        "seq": seq,
        "payload": {
            "type": "session_event",
            "payload": {
                "session_id": sess_id,
                "event": {
                    "type": "block_event",
                    "payload": {
                        "block_id": blk_id,
                        "creator_name": "com.superlogical.terminal",
                        "name": "program_status_changed",
                        "payload": {
                            "id": "",
                            "reason": "report",
                            "record": {
                                "state": "working",
                                "app": "codex",
                                "updated_at": "2026-11-29T17:00:00Z"
                            }
                        }
                    }
                }
            }
        }
    });
    ws.send(Message::Text(ev.to_string().into()))
}

fn dispatch_rex_method(
    method: &str,
    payload: &Value,
    inner: &Arc<Mutex<FakeRexInner>>,
    event_scope_all: &mut bool,
) -> DispatchOutcome {
    match method {
        "session.bootstrap" => {
            assert_eq!(payload["attach_session_ids"], json!([]));
            assert!(matches!(
                payload["event_scope"].as_str(),
                Some("all" | "session")
            ));
            let g = inner.lock().unwrap();
            let sessions: Vec<Value> = g
                .sessions
                .iter()
                .map(|(id, label)| json!({ "session_id": id, "label": label }))
                .collect();
            if payload["event_scope"] == "all" {
                *event_scope_all = true;
            }
            let mut status = json!({"instance_id": format!("fake-{}", g.generation)});
            if let Some(host_id) = &g.host_id {
                status["host_id"] = json!(host_id);
            }
            DispatchOutcome::ok(json!({
                "server_status": status,
                "attach_all":{"sessions":sessions},
                "selected_session":null,
                "attached_sessions":[]
            }))
        }
        "target.resolve" => {
            let g = inner.lock().unwrap();
            let query = payload["queries"][0].as_str().unwrap();
            let result = g.blocks.get(query).map_or_else(||json!({"status":"not_found"}),|b|
                json!({"status":"resolved","target":{"kind":"block","block_id":b.block_id,"session_id":b.session_id,"label":b.label}}));
            DispatchOutcome::ok(json!({"results":[result]}))
        }
        "session.list" => {
            let g = inner.lock().expect("lock");
            let sessions: Vec<Value> = g
                .sessions
                .iter()
                .map(|(id, label)| json!({ "session_id": id, "label": label }))
                .collect();
            DispatchOutcome::ok(json!({ "sessions": sessions }))
        }
        "session.list_blocks" => handle_list_blocks(payload, inner),
        "session.view" => handle_session_view(payload, inner),
        "session.new_split" | "session.new_window" | "session.new_block" => {
            let pause = inner.lock().unwrap().pauses.remove("spawn");
            if let Some(pause) = pause {
                pause.wait();
            }
            handle_spawn_block(method, payload, inner)
        }
        "session.set_block_label" => {
            let blk = payload["block_id"].as_str().unwrap_or_default();
            let label = payload["label"].as_str().unwrap_or_default().to_string();
            let mut g = inner.lock().expect("lock");
            if let Some(b) = g.blocks.get_mut(blk) {
                b.label = label;
                DispatchOutcome::ok(json!({ "revision": 2 }))
            } else {
                DispatchOutcome::err("not_found", 404, format!("no block {blk}"))
            }
        }
        "session.set_window_label" => {
            let wid = payload["window_id"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let label = payload["label"].as_str().unwrap_or_default().to_string();
            let mut g = inner.lock().expect("lock");
            g.window_labels.insert(wid, label);
            DispatchOutcome::ok(json!({ "revision": 2 }))
        }
        "block.close" => {
            let blk = payload["block_id"].as_str().unwrap_or_default().to_string();
            let mut g = inner.lock().expect("lock");
            if g.blocks.remove(&blk).is_some() {
                g.block_order.retain(|id| id != &blk);
                DispatchOutcome::ok(json!({ "block_id": blk, "revision": 3 }))
            } else {
                DispatchOutcome::err("not_found", 404, format!("no block {blk}"))
            }
        }
        "block.method" if payload["method"] == "input" => {
            handle_input(payload, inner, *event_scope_all)
        }
        "block.method" => handle_block_method(payload, inner),
        other => DispatchOutcome::err("not_found", 404, format!("unknown method {other}")),
    }
}

fn handle_list_blocks(payload: &Value, inner: &Arc<Mutex<FakeRexInner>>) -> DispatchOutcome {
    let sess = payload["session_id"].as_str().unwrap_or_default();
    let mut g = inner.lock().expect("lock");
    let blocks: Vec<Value> = g
        .block_order
        .iter()
        .filter_map(|id| g.blocks.get(id))
        .filter(|b| b.session_id == sess)
        .map(|b| {
            let mut obj = json!({
                "block_id": b.block_id,
                "label": b.label,
                "creator_name": b.creator_name,
                "flavor": if b.creator_name == "com.superlogical.terminal" {
                    "com.superlogical.terminal.shell"
                } else {
                    "custom.flavor"
                },
                "placement": b.placement,
                "window_id": if b.placement == "placed" {
                    Value::String(b.window_id.clone())
                } else {
                    Value::Null
                },
            });
            if let Some(host_id) = &b.host_id {
                obj["host_id"] = json!(host_id);
            }
            if let Some(host) = &b.host {
                obj["host"] = json!(host);
            }
            obj
        })
        .collect();
    let pause = g.pauses.remove("list");
    drop(g);
    if let Some(pause) = pause {
        pause.wait();
    }
    DispatchOutcome::ok(json!({ "blocks": blocks }))
}

fn handle_session_view(payload: &Value, inner: &Arc<Mutex<FakeRexInner>>) -> DispatchOutcome {
    let sess = payload["session_id"].as_str().unwrap_or_default();
    let g = inner.lock().expect("lock");
    let mut win_order: Vec<String> = Vec::new();
    let mut win_blocks: HashMap<String, Vec<Value>> = HashMap::new();
    for id in &g.block_order {
        let Some(b) = g.blocks.get(id) else {
            continue;
        };
        if b.session_id != sess || b.placement != "placed" {
            continue;
        }
        if !win_blocks.contains_key(&b.window_id) {
            win_order.push(b.window_id.clone());
        }
        win_blocks
            .entry(b.window_id.clone())
            .or_default()
            .push(json!({ "block_id": b.block_id }));
    }
    let windows: Vec<Value> = win_order
        .into_iter()
        .map(|wid| {
            let lbl = g
                .window_labels
                .get(&wid)
                .cloned()
                .unwrap_or_else(|| "Window 1".into());
            let blocks = win_blocks.remove(&wid).unwrap_or_default();
            json!({
                "window_id": wid,
                "label": lbl,
                "layers": [{ "blocks": blocks }],
            })
        })
        .collect();
    DispatchOutcome::ok(json!({ "session_id": sess, "windows": windows }))
}

fn handle_spawn_block(
    method: &str,
    payload: &Value,
    inner: &Arc<Mutex<FakeRexInner>>,
) -> DispatchOutcome {
    let sess = payload["session_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let (block_node, placement) = if method == "session.new_block" {
        (payload, "detached")
    } else {
        if method == "session.new_split"
            && payload.get("anchor_id").is_some_and(|v| !v.is_null())
            && payload.get("window_id").is_some_and(|v| !v.is_null())
        {
            return DispatchOutcome::err(
                "bad_request",
                400,
                "cannot specify both anchor_id and window_id".into(),
            );
        }
        (&payload["layout"]["block"], "placed")
    };
    let options = &block_node["options"];
    let key = payload["idempotency_key"].as_str().unwrap();
    assert!(!key.is_empty() && key.len() <= 128);
    inner.lock().unwrap().launches.push(payload.clone());
    let label = block_node["label"].as_str().unwrap_or("").to_string();
    let cwd = options["cwd"].as_str().unwrap_or("/tmp").to_string();
    let command: Vec<String> = options["command"].as_array().map_or_else(Vec::new, |arr| {
        arr.iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect()
    });

    let mut g = inner.lock().expect("lock");
    if !g.sessions.iter().any(|(id, _)| id == &sess) {
        return DispatchOutcome::err("session_not_found", 404, format!("no session {sess}"));
    }
    g.next_block_seq += 1;
    g.spawn_count += 1;
    let block_id = format!("block:spawned-{}", g.next_block_seq);
    let sess = if g.divert {
        "session:other".into()
    } else {
        sess
    };
    let spawn_osc_state = g.spawn_osc_state.clone().unwrap_or_else(|| "idle".into());
    let window_id = payload
        .get("window_id")
        .and_then(Value::as_str)
        .map_or_else(|| format!("window:{block_id}"), ToString::to_string);
    if placement == "placed" {
        let initial_win_label = payload
            .get("window_label")
            .and_then(Value::as_str)
            .map_or_else(|| "Window 1".into(), ToString::to_string);
        g.window_labels
            .entry(window_id.clone())
            .or_insert(initial_win_label);
    }
    g.block_order.push(block_id.clone());
    g.blocks.insert(
        block_id.clone(),
        FakeBlock {
            session_id: sess,
            block_id: block_id.clone(),
            label,
            creator_name: "com.superlogical.terminal".into(),
            host_id: None,
            host: None,
            cwd,
            command,
            placement: placement.into(),
            window_id,
            osc_state: spawn_osc_state,
            osc_kind: None,
            replies: HashMap::new(),
            auto_work_on_enter: true,
            exited: false,
            pastes: Vec::new(),
            keys: Vec::new(),
            delay_ms: 0,
        },
    );
    if method == "session.new_block" {
        DispatchOutcome::ok(json!({
            "block_id": block_id,
            "revision": 1,
        }))
    } else {
        DispatchOutcome::ok(json!({
            "anchor_id": payload.get("anchor_id").cloned().unwrap_or(Value::Null),
            "block_ids": [block_id],
            "split_ids": ["split:1"],
            "revision": 1,
        }))
    }
}

fn handle_block_method(payload: &Value, inner: &Arc<Mutex<FakeRexInner>>) -> DispatchOutcome {
    let blk = payload["block_id"].as_str().unwrap_or_default();
    let b_method = payload["method"].as_str().unwrap_or_default();
    let g = inner.lock().expect("lock");
    let Some(b) = g.blocks.get(blk) else {
        return DispatchOutcome::err("not_found", 404, format!("no block {blk}"));
    };
    if let Some(reply) = b.replies.get(b_method) {
        return match reply {
            Some(data) => DispatchOutcome::ok(data.clone()),
            None => DispatchOutcome::err("unavailable", 503, format!("{b_method} unavailable")),
        };
    }
    match b_method {
        "process" => {
            let last_exit = if b.exited {
                json!({ "exit_code": 0 })
            } else {
                Value::Null
            };
            DispatchOutcome::ok(json!({
                "last_exit": last_exit,
                "foreground": {
                    "pid": 1234,
                    "user_id": 1000,
                    "name": b.command.first().cloned().unwrap_or_else(|| "bash".into()),
                    "cwd": b.cwd,
                }
            }))
        }
        "pwd" => DispatchOutcome::ok(json!({ "pwd": format!("file://localhost{}", b.cwd) })),
        "program_status" => {
            let mut rec = serde_json::Map::new();
            rec.insert("state".into(), Value::String(b.osc_state.clone()));
            rec.insert(
                "updated_at".into(),
                Value::String("2026-11-29T17:00:00Z".into()),
            );
            if let Some(kind) = &b.osc_kind {
                rec.insert("kind".into(), Value::String(kind.clone()));
            }
            DispatchOutcome::ok(json!({ "records": [Value::Object(rec)] }))
        }
        other => DispatchOutcome::err("bad_request", 400, format!("unknown block method {other}")),
    }
}

fn handle_input(
    payload: &Value,
    inner: &Arc<Mutex<FakeRexInner>>,
    event_scope_all: bool,
) -> DispatchOutcome {
    let sess = payload["session_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let blk = payload["block_id"].as_str().unwrap_or_default().to_string();
    let parts = payload["args"]["parts"].as_array().expect("input parts");
    let delay = inner
        .lock()
        .unwrap()
        .blocks
        .get(&blk)
        .map_or(0, |b| b.delay_ms);
    if delay > 0 && parts.iter().any(|p| p.get("key").is_some()) {
        thread::sleep(Duration::from_millis(delay));
    }
    let mut g = inner.lock().unwrap();
    g.input_parts.push(json!(parts));
    let Some(b) = g.blocks.get_mut(&blk).filter(|b| b.session_id == sess) else {
        return DispatchOutcome::err("not_found", 404, format!("no block {blk}"));
    };
    let mut post_event = None;
    let mut bytes = 0;
    for part in parts {
        if let Some(text) = part["paste"].as_str() {
            bytes += text.len();
            b.pastes.push(text.into());
        } else if let Some(key) = part["key"].as_str() {
            bytes += 1;
            b.keys.push(key.into());
            if key == "enter" && b.auto_work_on_enter && event_scope_all {
                b.osc_state = "working".into();
                post_event = Some((sess.clone(), blk.clone()));
            }
        } else {
            panic!("unexpected input part")
        }
    }
    DispatchOutcome {
        payload: Ok(json!({"bytes_written":bytes})),
        post_event,
    }
}

pub struct DaemonProcess {
    pub child: Child,
    pub socket_path: PathBuf,
    pub db_path: PathBuf,
    pub rex_socket_path: PathBuf,
    pub receipt_path: PathBuf,
}

impl DaemonProcess {
    pub fn spawn(
        dir: &Path,
        rex_socket: &Path,
        tick_ms: u64,
        observe_ms: u64,
        fault_points: Option<&str>,
        fault_socket: Option<&Path>,
    ) -> Self {
        Self::spawn_with_args(
            dir,
            rex_socket,
            tick_ms,
            observe_ms,
            fault_points,
            fault_socket,
            &[],
        )
    }

    pub fn spawn_with_args(
        dir: &Path,
        rex_socket: &Path,
        tick_ms: u64,
        observe_ms: u64,
        fault_points: Option<&str>,
        fault_socket: Option<&Path>,
        extra_args: &[&str],
    ) -> Self {
        let socket_path = dir.join("crest.sock");
        let db_path = dir.join("crest.sqlite3");
        let receipt_path = dir.join("last-response.ndjson");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_crestd"));
        cmd.arg("--socket")
            .arg(&socket_path)
            .arg("--db")
            .arg(&db_path)
            .arg("--rex-socket")
            .arg(rex_socket)
            .arg("--tick-ms")
            .arg(tick_ms.to_string())
            .arg("--observe-ms")
            .arg(observe_ms.to_string())
            .args(extra_args)
            .env("CREST_DISABLE_WORKSPACE_TRUST", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        if let Some(points) = fault_points {
            cmd.env("CREST_TEST_FAULT_POINTS", points);
        }
        if let Some(fsock) = fault_socket {
            cmd.env("CREST_TEST_FAULT_SOCKET", fsock);
        }

        let child = cmd.spawn().expect("spawn crestd");
        Self {
            child,
            socket_path,
            db_path,
            rex_socket_path: rex_socket.to_path_buf(),
            receipt_path,
        }
    }

    pub fn wait_socket_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if UnixStream::connect(&self.socket_path).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "crestd socket {} did not become connectable in time",
            self.socket_path.display()
        );
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn run_crest(
    daemon: &DaemonProcess,
    envs: &[(&str, &str)],
    args: &[&str],
) -> (bool, String, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crest"));
    cmd.arg("--socket").arg(&daemon.socket_path);
    cmd.env("CREST_RECEIPT_PATH", &daemon.receipt_path);
    cmd.env_remove("CREST_EXPECT_DATABASE");
    cmd.env_remove("CREST_INCARNATION_ID");
    cmd.env_remove("CREST_AGENT_ID");
    cmd.env_remove("REX_SESSION");
    cmd.env_remove("REX_BLOCK");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.args(args);
    let out = cmd.output().expect("run crest cli");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

pub fn accept_fault(listener: &UnixListener, expected_point: &str) -> UnixStream {
    let (stream, _) = listener.accept().expect("accept fault rendezvous");
    let mut line = String::new();
    BufReader::new(stream.try_clone().expect("clone"))
        .read_line(&mut line)
        .expect("read fault point");
    assert_eq!(line.trim(), expected_point);
    stream
}

pub fn release_fault(mut stream: UnixStream) {
    stream.write_all(&[1]).expect("release fault point");
    stream.flush().expect("flush fault release");
}

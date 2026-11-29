# Rex Control Protocol (`rex.control.v1`, API Revisions 18–24)

Crest speaks directly to Rex's control WebSocket over its local Unix domain socket (default Linux: `$XDG_RUNTIME_DIR/rex/server.sock`, macOS: `~/Library/Application Support/rex/server.sock`, override: `$CREST_REX_SOCKET` or `$REX_SERVER`). Verified live against `rex 0.1.0-preview.25` (API revision 24).

## Transport & Handshake

1. Connect a Unix stream socket to Rex's `server.sock`.
2. Perform an HTTP/1.1 WebSocket upgrade to `ws://localhost/api/control` with header `Sec-WebSocket-Protocol: rex.control.v1`.
3. Send `hello` text frame:
   ```json
   {
     "type": "hello",
     "api_revision": 24,
     "api_min_revision": 18,
     "client": {
       "kind": "agent",
       "name": "crestd",
       "version": "0.1.0"
     }
   }
   ```
4. Receive `welcome` text frame and require `protocol == "rex.control.v1"` and `api_revision` in `18..=24`.
5. Call `session.attach` before any session-scoped RPC (`session.list_blocks`, `session.new_split`, `session.set_block_label`, `block.close`, `block.method`, `block.event`); live `rex` rejects unattached session calls with `conflict` (status 409).

## Request / Response / Event Framing

- **Request:** `{"type":"request","id":"1","method":"<name>","payload":{...}}`
- **Response:** `{"type":"response","id":"1","seq":<int>,"payload":{...}}` or `{"type":"response","id":"1","seq":<int>,"error":{"code":"...","message":"...","status":<int>}}`
- **Event:** `{"type":"event","seq":<int>,"payload":{"type":"session_event","payload":{"session_id":"...","event":{"type":"block_event","payload":{"block_id":"...","creator_name":"com.superlogical.terminal","name":"program_status_changed","payload":{...}}}}}}`

## Methods Used by Crest

| Method | Purpose | Key Input Fields |
| --- | --- | --- |
| `session.list` | Enumerate active Rex sessions | `{}` |
| `session.list_blocks` | Enumerate blocks & labels in a session | `{"session_id"}` |
| `session.attach` | Subscribe connection to session `block_event` stream | `{"session_id"}` |
| `session.new_split` | Spawn a terminal block beside an anchor/focused block | `{"session_id","direction","side","layout","focus":false}` |
| `session.new_window` | Spawn a terminal block when a session has no placed blocks | `{"session_id","layout","focus":false}` |
| `session.set_block_label` | Project Crest public alias onto a block | `{"session_id","block_id","label"}` |
| `block.close` | Close a retired agent's Rex block | `{"session_id","block_id"}` |
| `block.event` | Inject `paste` then `key` (`enter`) into a block | `{"session_id","block_id","event":{"type","payload"}}` |
| `block.method` | Query `com.superlogical.terminal` block methods | `{"session_id","block_id","method":"process" \| "pwd" \| "program_status","args":{}}` |

## Terminal Layout & Input Payloads

- **Terminal spawn node** (`flavor: "com.superlogical.terminal.shell"`):
  - `options`: `cwd`, `command` (`string[]`), `exit: {"on_completion": false}`.
  - **Important:** `options_schema` sets `additionalProperties: false` and has no `env` field. Never include `env`.
- **Paste event:** `{"type":"paste","payload":{"text":"<envelope>"}}`
- **Enter key press:**
  ```json
  {
    "type": "key",
    "payload": {
      "key": "enter",
      "mods": "",
      "consumed_mods": "",
      "text": "\r",
      "unshifted_codepoint": 13,
      "composing": false,
      "action": "press"
    }
  }
  ```

## OSC 7501 (`program_status`) Schema

`block.method` `"program_status"` returns `{"records": [...]}` where the root record (`id` omitted or `""`) reports:
- `state`: `"idle" | "working" | "done" | "blocked" | "error"`
- `kind` (when `blocked`): `"permission" | "question" | "auth"`
- `app`, `title`, `msg`, `updated_at`, `owner: {"pid","name"}`

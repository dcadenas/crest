// OpenCode TUI plugin: report this pane's selected root session to crestd via
// `crest session-report`. OpenCode V2 loads TUI plugins from cli.json
// ("plugins": ["./crest-opencode"], a directory whose tui.js re-exports this file);
// V1 loads it from tui.jsonc ("plugin").
//
// The full TUI owns session selection (a shared server cannot know which pane a
// session belongs to), so this runs in the TUI, not as a server plugin. OpenCode's
// `/clear` only allocates the replacement session with the next prompt (Crest's
// `on_next_prompt` rotation); the route then selects it and the change is reported.
// Rex exports only REX_BLOCK; crestd resolves the session from the block.
import { execFile } from "node:child_process";

const POLL_MS = 500;

function reporter() {
  let lastReported;
  return (sessionID) => {
    if (!sessionID || sessionID === lastReported) return;
    lastReported = sessionID;
    execFile(
      process.env.CREST_BIN || "crest",
      ["session-report", "--session-id", sessionID, "--backend", "opencode"],
      { timeout: 5000 },
      () => {},
    );
  };
}

function rootOf(id, lookup) {
  const seen = new Set();
  while (typeof id === "string" && !seen.has(id)) {
    seen.add(id);
    const session = lookup(id);
    if (!session) return undefined;
    if (!session.parentID) return id;
    id = session.parentID;
  }
  return undefined;
}

// V2 TUI lifecycle.
function setup(api) {
  if (!process.env.REX_BLOCK) return;
  const report = reporter();
  const sync = () => {
    const route = api.ui.router.current();
    if (route?.type !== "session") return;
    report(rootOf(route.sessionID, (id) => api.data.session.get(id)));
  };
  sync();
  const poll = setInterval(sync, POLL_MS);
  return () => clearInterval(poll);
}

// V1 TUI lifecycle.
async function tui(api) {
  if (!process.env.REX_BLOCK) return;
  const report = reporter();
  const sync = () => {
    const route = api.route.current;
    if (route?.name !== "session") return;
    report(rootOf(route.params?.sessionID, (id) => api.state.session.get(id)));
  };
  sync();
  const poll = setInterval(sync, POLL_MS);
  api.lifecycle.onDispose(() => clearInterval(poll));
}

export default {
  id: "crest.opencode.session-report",
  setup,
  tui,
};

// OpenCode plugin: report this pane's root session to crestd via `crest session-report`.
//
// OpenCode's `/clear` only allocates a new session with the next submitted prompt
// (Crest's `on_next_prompt` rotation), so the report rides `chat.message`. Child
// (subagent) sessions are skipped, and an unchanged id is not re-reported.
import { execFile } from "node:child_process";

const childSessions = new Set();
let lastReported;

function report(sessionID) {
  if (!sessionID || sessionID === lastReported || childSessions.has(sessionID)) {
    return;
  }
  lastReported = sessionID;
  execFile(
    process.env.CREST_BIN || "crest",
    ["session-report", "--session-id", sessionID, "--backend", "opencode"],
    { timeout: 5000 },
    () => {},
  );
}

export const CrestSessionPlugin = async () => {
  // Rex exports only REX_BLOCK; crestd resolves the session from the block.
  if (!process.env.REX_BLOCK) {
    return {};
  }
  return {
    "chat.message": async ({ sessionID }) => report(sessionID),
    event: async ({ event }) => {
      const info = event?.properties?.info;
      if (info?.id && info.parentID) {
        childSessions.add(info.id);
      }
    },
  };
};

export default { CrestSessionPlugin };

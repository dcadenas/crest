//! Progressive CLI help: `crest --help` lists commands; `crest <command> --help` details one.

use std::fmt::Write as _;

/// One subcommand's help entry.
#[derive(Debug)]
struct CommandHelp {
    name: &'static str,
    group: &'static str,
    summary: &'static str,
    usage: &'static [&'static str],
    notes: &'static [&'static str],
}

const GROUPS: &[&str] = &[
    "Messaging",
    "Scheduled tells",
    "Pull replies",
    "Identity and lifecycle",
    "Context reset",
    "Socket waiters",
    "Operations",
];

const COMMANDS: &[CommandHelp] = &[
    CommandHelp {
        name: "tell",
        group: "Messaging",
        summary: "Send one-way information; no reply is owed.",
        usage: &[
            "tell <TARGET> [--host LABEL] (--body TEXT | --file PATH | --stdin) [--from-operator]",
            "     [--due-in DUR | --due-at RFC3339 | --due-at-ms MS] [--every DUR]",
        ],
        notes: &[
            "Use `ask` instead when you need an answer.",
            "TARGET may be `alias` (local) or `host:alias` (peer host). Or pass --host LABEL.",
            "--due-* and --every create a scheduled tell; list them with `crest schedules`.",
            "--from-operator sends without a calling agent (operator shells outside Rex).",
        ],
    },
    CommandHelp {
        name: "ask",
        group: "Messaging",
        summary: "Send a question or task that the target must answer.",
        usage: &[
            "ask <TARGET> [--host LABEL] (--body TEXT | --file PATH | --stdin)",
            "    [--reply-delivery inject|pull] [--remind-after-ms MS | --no-remind]",
        ],
        notes: &[
            "TARGET may be `alias` (local) or `host:alias` (peer host). Or pass --host LABEL.",
            "Keep the returned message_id: it is the ask id for reply, cancel, and ask-info.",
            "The target answers with `crest reply <ask-id> --final`; the reply wakes your block.",
            "Reminders default to every 45m and fire only while the owing block is idle.",
            "--reply-delivery pull: read replies with `crest replies-claim`, `replies`, `replies-ack`.",
        ],
    },
    CommandHelp {
        name: "reply",
        group: "Messaging",
        summary: "Answer an ask you owe.",
        usage: &["reply <ASK_ID> (--progress | --final) (--body TEXT | --file PATH | --stdin)"],
        notes: &[
            "Only the owing agent can reply.",
            "--final resolves the ask once its delivery is accepted.",
            "--progress sends a status update and keeps the ask open.",
        ],
    },
    CommandHelp {
        name: "pending",
        group: "Messaging",
        summary: "List open asks.",
        usage: &["pending [--agent NAME | --mine]"],
        notes: &[
            "--mine shows questions you asked and questions you owe. --agent NAME shows both for that agent.",
            "Both filters also mark that agent's unseen cancellations as seen. Use no filter to list all open questions.",
            "Replies wake your block. Do not poll while waiting for an answer.",
        ],
    },
    CommandHelp {
        name: "ask-info",
        group: "Messaging",
        summary: "Show one ask's obligation record, including its original body.",
        usage: &["ask-info <ASK_ID>"],
        notes: &["Use it to recover context when a <crest-reminder> arrives."],
    },
    CommandHelp {
        name: "cancel",
        group: "Messaging",
        summary: "Cancel an open ask and notify the other participant.",
        usage: &["cancel <ASK_ID> --reason TEXT"],
        notes: &[
            "Either participant can cancel. A renew prepare ask is cancelled with `renew-cancel`.",
        ],
    },
    CommandHelp {
        name: "reminder-snooze",
        group: "Messaging",
        summary: "Push an ask's next reminder later (owing agent only).",
        usage: &["reminder-snooze <ASK_ID> (--for DUR | --until-ms MS)"],
        notes: &[],
    },
    CommandHelp {
        name: "reminder-interval",
        group: "Messaging",
        summary: "Lengthen an ask's reminder interval (owing agent only; never shorter).",
        usage: &["reminder-interval <ASK_ID> --every DUR"],
        notes: &[],
    },
    CommandHelp {
        name: "reminder-disable",
        group: "Messaging",
        summary: "Stop an ask's reminders (either participant).",
        usage: &["reminder-disable <ASK_ID>"],
        notes: &[],
    },
    CommandHelp {
        name: "schedules",
        group: "Scheduled tells",
        summary: "List delayed and repeating tells.",
        usage: &["schedules [--agent NAME | --agent-id ID] [--all]"],
        notes: &["--all includes cancelled and finished schedules."],
    },
    CommandHelp {
        name: "schedule-cancel",
        group: "Scheduled tells",
        summary: "Cancel a repeating schedule, or a delayed tell before it is written.",
        usage: &["schedule-cancel (<SCHEDULE_ID> | --delivery-id ID) --reason TEXT"],
        notes: &["Only the requester, the target agent, or the operator can cancel."],
    },
    CommandHelp {
        name: "replies-claim",
        group: "Pull replies",
        summary: "Take the exclusive lease for reading a pull ask's replies.",
        usage: &["replies-claim <ASK_ID>"],
        notes: &["Claiming again rotates the lease; older leases then fail with `stale_lease`."],
    },
    CommandHelp {
        name: "replies",
        group: "Pull replies",
        summary: "Read a pull ask's replies after a cursor, optionally long-polling.",
        usage: &["replies <ASK_ID> --after CURSOR [--lease ID] [--timeout DUR]"],
        notes: &["Start with --after 0. Reading never consumes events; --timeout waits up to 60s."],
    },
    CommandHelp {
        name: "replies-ack",
        group: "Pull replies",
        summary: "Acknowledge a pull reply exactly once; a final reply resolves the ask.",
        usage: &["replies-ack <ASK_ID> <MESSAGE_ID> --lease ID"],
        notes: &[],
    },
    CommandHelp {
        name: "source",
        group: "Identity and lifecycle",
        summary: "Locate the current native Codex message or read its turn activity.",
        usage: &[
            "source [--bind]",
            "source --id codex:ID [--previous | --find TEXT]",
            "source --activity INCARNATION_ID",
        ],
        notes: &[
            "Run in the Codex block. --bind reports its current thread to Crest.",
            "The default returns the latest message ID without text. --id returns the original input.",
            "--previous includes the previous final answer. --find includes earlier answers with TEXT.",
            "--activity reports timestamps and turn state only. It never includes chat text.",
        ],
    },
    CommandHelp {
        name: "adopt",
        group: "Identity and lifecycle",
        summary: "Give a running Rex agent an ID from inside its block or another terminal.",
        usage: &[
            "adopt [--rex-session SID] [--rex-block BID] [--name N] [--backend B]",
            "      [--logical-id ID] [--parentless | --parent-id ID]",
        ],
        notes: &[
            "Inside a block, crest adopt uses $REX_BLOCK. For a peer, check crest who --all and rex ls.",
            "From outside, use crest adopt --rex-session SID --rex-block BID for the verified unbound peer.",
            "A new identity uses a valid custom block label or the working directory for a default label.",
            "The foreground program supplies the backend. No native hook is required.",
            "For direct launches in a dedicated session, see crestd --help for --auto-adopt-session SID.",
            "Verify with crest who --rex-block BID and use your own identity to send.",
            "Adopting a retired name in the same home directory continues that identity and its asks.",
        ],
    },
    CommandHelp {
        name: "start",
        group: "Identity and lifecycle",
        summary: "Open a new Rex block and launch a coding agent in it.",
        usage: &[
            "start [--name N] [--host LABEL] [--cwd DIR] [--backend B] [--wait-ready] [--parentless | --parent-id ID]",
            "      [--logical-id ID] [--requested-model M] [--requested-provider P] [--requested-effort E]",
            "      [--rex-session ID] [--placement split|window|detached] [--window-label LABEL]",
            "      [--split-direction horizontal|vertical] [--readiness-timeout-ms MS]",
            "      [--split-side before|after] [--anchor-block ID | --window-id ID] [--ratio F] [--focus]",
            "      [(--tell | --ask) (--body TEXT | --file PATH | --stdin)] [--reply-delivery inject|pull]",
            "      [--from-operator] [--executable PATH] [--env KEY=VALUE]... [--arg ARG]... [-- ARG...]",
        ],
        notes: &[
            "--backend defaults to codex and --cwd to the current directory.",
            "--host LABEL launches on a federated peer host and requires an explicit --cwd DIR on that host.",
            "Use --rex-session after start to select the destination. Before start it identifies the caller.",
            "Use --executable with an absolute path to run a wrapper for --backend without searching PATH.",
            "Repeat --env KEY=VALUE for non-secret launch variables. REX_ names are reserved.",
            "--wait-ready waits for idle or working. A blocked startup waits without input until it clears or the deadline expires.",
            "--tell/--ask deliver a first message once the agent is ready.",
        ],
    },
    CommandHelp {
        name: "handoff",
        group: "Identity and lifecycle",
        summary: "Launch a replacement for a ready agent and supersede the old incarnation.",
        usage: &["handoff --replace INCARNATION-ID|ALIAS <start flags...>"],
        notes: &[
            "The logical identity and its asks carry over.",
            "The old block keeps running and is relabeled `<name> (old #<id>)`; close it with `crest retire --incarnation <superseded-id> --close-block`.",
        ],
    },
    CommandHelp {
        name: "rename",
        group: "Identity and lifecycle",
        summary: "Change a ready agent's public name and Rex block label.",
        usage: &["rename [ALIAS] --name NEW-NAME"],
        notes: &[],
    },
    CommandHelp {
        name: "retire",
        group: "Identity and lifecycle",
        summary: "End an agent's incarnation; its open asks become orphaned.",
        usage: &[
            "retire (<TARGET> | --agent-id ID | --incarnation ID) [--close-block [--if-idle]]",
        ],
        notes: &[
            "Without --close-block the Rex block stays open.",
            "--if-idle requires `--incarnation ID --close-block` and a verified idle/done Rex block (plus no active asks when retiring a ready incarnation).",
            "--incarnation ID --close-block also closes a superseded handoff predecessor's block.",
        ],
    },
    CommandHelp {
        name: "session-report",
        group: "Identity and lifecycle",
        summary: "Record the harness's native session id for this block.",
        usage: &[
            "session-report --session-id ID [--backend B] [--rex-session SID] [--rex-block BID]",
            "session-report --hook agy",
        ],
        notes: &[
            "Configured hooks add a native ID to a bound block. See crest adopt --help for an unregistered peer.",
            "Use --hook agy on PreInvocation. It reads hook JSON on stdin and returns {} without replacing the CLI receipt.",
            "`clear` and `renew` use native session changes as rotation proof.",
        ],
    },
    CommandHelp {
        name: "who",
        group: "Identity and lifecycle",
        summary: "List agents, or inspect one name's claimants.",
        usage: &[
            "who [NAME | --rex-block ID | --agent-id ID | --incarnation-id ID] [--host LABEL] [--all]",
            "    [--history | --resolve | --refresh]",
        ],
        notes: &[
            "--host LABEL lists agents on a federated peer host (see `crest peer list`).",
            "--all includes retired, lost, and superseded incarnations.",
            "An agent running in Rex may still need a Crest binding. See crest adopt --help.",
        ],
    },
    CommandHelp {
        name: "whoami",
        group: "Identity and lifecycle",
        summary: "Show the calling agent's identity.",
        usage: &["whoami"],
        notes: &[],
    },
    CommandHelp {
        name: "name-info",
        group: "Identity and lifecycle",
        summary: "Show every claimant and unresolved ask for a public name.",
        usage: &["name-info <ALIAS>"],
        notes: &[],
    },
    CommandHelp {
        name: "attribution",
        group: "Identity and lifecycle",
        summary: "Show an agent's parentage and requested model attribution.",
        usage: &[
            "attribution [ALIAS | --rex-block ID | --agent-id ID | --incarnation-id ID] [--refresh]",
        ],
        notes: &[],
    },
    CommandHelp {
        name: "report",
        group: "Identity and lifecycle",
        summary: "Summarize agents, open asks, held deliveries, and recent notices.",
        usage: &["report [--live] [--active]"],
        notes: &[
            "Check rex_observed before treating the report as a live observation.",
            "With --live, verify database_path, rex_socket_path, rex_api_revision and rex_instance_id.",
            "If Rex could not be observed, check rex_error before acting.",
        ],
    },
    CommandHelp {
        name: "clear",
        group: "Context reset",
        summary: "Submit the backend's clear command (/clear or /new) to an agent.",
        usage: &["clear [<TARGET> | --agent-id ID | --incarnation ID]"],
        notes: &[
            "Claude Code, pi, and grok must report a new session before the clear succeeds.",
            "Codex, OpenCode, and agy start the new session with the next prompt.",
        ],
    },
    CommandHelp {
        name: "renew",
        group: "Context reset",
        summary: "Run a prepare ask, clear the context, then inject a resume prompt.",
        usage: &[
            "renew [--agent-id ID --incarnation-id ID] --prepare-prompt TEXT --prompt TEXT",
            "      --on-timeout abort|proceed [--prepare-timeout DUR]",
            "      [--due-in DUR | --due-at RFC3339 | --due-at-ms MS] [--every DUR]",
        ],
        notes: &[
            "Without a target, renew acts on the calling agent.",
            "--every counts only time the agent spends working or blocked.",
        ],
    },
    CommandHelp {
        name: "renew-cancel",
        group: "Context reset",
        summary: "Cancel a renew that is not mid-clear.",
        usage: &["renew-cancel <RENEW_ID> --reason TEXT"],
        notes: &[],
    },
    CommandHelp {
        name: "waiter-register",
        group: "Socket waiters",
        summary: "Create an identity that receives messages over the Crest socket, not a Rex block.",
        usage: &["waiter-register --name NAME (--parentless | --parent-id ID) [--persistent]"],
        notes: &[
            "Use --persistent only for a durable service. It keeps queued deliveries until ACK or explicit retirement.",
            "The client then sends `inbox.claim` on crest.sock and acknowledges each delivery with `inbox.ack`.",
        ],
    },
    CommandHelp {
        name: "waiter-retire",
        group: "Socket waiters",
        summary: "Retire a socket waiter and cancel the asks it is waiting on.",
        usage: &["waiter-retire (<ALIAS> | --logical-id ID)"],
        notes: &[],
    },
    CommandHelp {
        name: "notice",
        group: "Operations",
        summary: "Record an operator notice.",
        usage: &["notice (--body TEXT | --file PATH | --stdin)"],
        notes: &[],
    },
    CommandHelp {
        name: "notices",
        group: "Operations",
        summary: "List recent operator notices (unknown outcomes, lost agents, stalls).",
        usage: &["notices [--limit N]"],
        notes: &[],
    },
    CommandHelp {
        name: "recover",
        group: "Operations",
        summary: "Reconcile durable state after a crash; never resends anything.",
        usage: &["recover"],
        notes: &[],
    },
    CommandHelp {
        name: "peer",
        group: "Operations",
        summary: "Manage federated peer hosts (another machine's crestd over rex forward).",
        usage: &[
            "peer add <LABEL> (<REX_ENDPOINT> | --unix-socket PATH) [--remote-socket PATH]",
            "peer list",
            "peer rename <OLD> <NEW>",
            "peer remove <LABEL>",
            "peer sync-rex [--remote-socket PATH]",
        ],
        notes: &[
            "Default transport tunnels the peer's crestd socket through `rex -S <endpoint> forward`.",
            "--unix-socket connects directly to a local socket path (tests or manual forwards).",
            "peer rename only changes Crest's local label; it does not edit Rex's host list or drop the live tunnel.",
            "peer list reports live tunnel state, pair_state, queued_deliveries, and any last_error.",
            "sync-rex imports hosts from `rex hosts list --json`.",
        ],
    },
];

const GLOBAL_FLAGS: &str = "\
Global flags:
  --socket PATH          Override the crestd Unix socket
  CREST_EXPECT_DATABASE  Set this environment variable to require the exact absolute database path
  --sender-id ID         Act as an explicit Crest agent id
  --session ID           Resolve the caller by native harness session id
  --rex-session ID       Explicit Rex session (default: $REX_SESSION, else resolved from the block)
  --rex-block ID         Explicit Rex block (default: $REX_BLOCK)
  --idempotency-key KEY  Reuse one operation key for the same request
  --json                 Pretty-print JSON output
  --rpc-json             Emit one complete daemon response, including structured errors
  --skill [TOPIC]        Read the agent skill or a reference, e.g. crest --skill lifecycle
  --version              Print the version
";

/// Top-level help: commands grouped with one-line summaries.
#[must_use]
pub fn overview() -> String {
    let width = COMMANDS.iter().map(|c| c.name.len()).max().unwrap_or(0);
    let mut out = String::from(
        "crest — durable inter-agent coordination over Rex\n\n\
         Usage: crest [global flags] <command> [args]\n\
         Run `crest <command> --help` for a command's flags and details.\n",
    );
    for group in GROUPS {
        out.push('\n');
        out.push_str(group);
        out.push_str(":\n");
        for cmd in COMMANDS.iter().filter(|c| c.group == *group) {
            let _ = writeln!(out, "  {:width$}  {}", cmd.name, cmd.summary);
        }
    }
    out.push('\n');
    out.push_str(GLOBAL_FLAGS);
    out
}

/// Help for one subcommand, or `None` when the name is not a command.
#[must_use]
pub fn command(name: &str) -> Option<String> {
    let cmd = COMMANDS.iter().find(|c| c.name == name)?;
    let mut out = format!("{}\n\nUsage:\n", cmd.summary);
    for (i, line) in cmd.usage.iter().enumerate() {
        out.push_str(if i == 0 { "  crest " } else { "        " });
        out.push_str(line);
        out.push('\n');
    }
    if !cmd.notes.is_empty() {
        out.push('\n');
        for note in cmd.notes {
            out.push_str(note);
            out.push('\n');
        }
    }
    Some(out)
}

/// Every documented subcommand name.
#[cfg(test)]
fn command_names() -> Vec<&'static str> {
    COMMANDS.iter().map(|c| c.name).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_has_a_known_group_and_usage() {
        for cmd in COMMANDS {
            assert!(
                GROUPS.contains(&cmd.group),
                "{} has unknown group",
                cmd.name
            );
            assert!(cmd.usage[0].starts_with(cmd.name), "{} usage", cmd.name);
        }
        assert!(
            command("tell")
                .expect("tell")
                .contains("crest tell <TARGET>")
        );
        assert!(command("nope").is_none());
    }

    #[test]
    fn every_documented_command_is_dispatched() {
        for name in command_names() {
            let args = ["crest".to_string(), name.to_string()];
            if let Err(err) = crate::cli::parse_args(args) {
                assert!(
                    !err.to_string().contains("unknown subcommand"),
                    "`{name}` is documented but not dispatched"
                );
            }
        }
    }
}

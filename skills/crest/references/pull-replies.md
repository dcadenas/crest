# Pull replies

Read before you send an ask with `--reply-delivery pull`, or before you run `replies-claim`, `replies`, or `replies-ack`.

Use pull replies when replies must not be typed into your Rex block, for example when an orchestrator reads them programmatically. Without `--reply-delivery pull`, replies are injected into the waiting block, which is the default and the right choice for interactive agents.

## Send

```sh
crest ask reviewer --reply-delivery pull --file ./task.md
```

Only `rex_prompt` agents can send pull asks. Replies and owing-side cancellations then go to an ask-scoped sink instead of your block.

## Read

1. Claim the lease: `crest replies-claim <ask-id>`. Keep the returned lease id.
2. Read events after a cursor: `crest replies <ask-id> --after 0 --lease <lease-id>`. Start at `0`, then pass the last cursor you saw.
3. Long-poll by adding `--timeout 30s` (maximum `60s`). Reading never consumes events.
4. Acknowledge each reply once: `crest replies-ack <ask-id> <message-id> --lease <lease-id>`. Acknowledging the final reply resolves the ask.

## Leases

- Claiming again rotates the lease. Calls with an older lease fail with `stale_lease`; claim again to get the current one.
- A second acknowledgement of the same message returns `already_acked`. No action is needed.

A queued final closes the reply stream to new messages while the waiting agent still owes an ACK. On `final_pending`, inspect `crest ask-info ID` and reconcile the existing final. Use the event's recorded sender and incarnation for historical checks. Events predating migration 006 do not have this proof.

If a client loses its launch response, inspect `crest ask-info ID` and match the original
body, waiting agent, owing agent and `delivery.target_incarnation_id`. An observed
answer may be from a later incarnation. Check the reply sender separately and reconcile
an uncertain delivery before taking any further action.

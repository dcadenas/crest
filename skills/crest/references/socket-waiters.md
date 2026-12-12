# Socket waiters

Read before you register or retire a socket waiter, or before a client speaks `inbox.claim` on the Crest socket.

A socket waiter is a Crest identity with no Rex block. It receives messages over `crest.sock` instead of terminal injection. Use one for a bot or service that must receive tells and asks from agents.

## Register and retire

```sh
crest waiter-register --name bot --parentless
crest waiter-retire bot
crest waiter-retire --logical-id 9
```

`waiter-register` returns an agent with `addressable: true` and `incarnation_id: null`.

A service that runs intermittently can opt in to an identity that outlives disconnects.

```sh
crest waiter-register --name service --parentless --persistent
crest who service --resolve
```

Check `addressable` and `persistent` on the resolved identity. Messages remain queued until the service explicitly acknowledges them or an operator retires it. Use `crest waiter-retire service` when decommissioning it.

## Receive

1. Connect to `crest.sock` and send `{"method":"inbox.claim","params":{"agent_id":ID}}` as one NDJSON line.
2. Read `inbox.delivery` events, one NDJSON line each.
3. Acknowledge each delivery with `{"method":"inbox.ack","params":{"delivery_id":ID}}` on the same connection.

Unacknowledged deliveries are offered again on the next claim.

## Disconnects and retirement

- Disconnecting keeps queued deliveries and starts the `--waiter-grace-ms` expiry. Reconnect before it ends.
- After the grace expires, Crest retires ordinary waiters. Persistent services are exempt.
- Retiring stops new deliveries and marks queued socket deliveries `target_unavailable`.
- Retiring cancels asks the waiter is waiting on and notifies the owing agents.
- A final reply to an ask the waiter sent resolves that ask only when the waiter acknowledges the reply's delivery.

# Experimental placement

Start `examples/a.json` and `examples/b.json` in separate worker processes. Then run `target/was-scheduler examples/scheduler.json`.

```sh
target/was -node shm://scheduler nodes
target/was -node shm://scheduler invoke inc 41
target/was -scheduler shm://scheduler invoke inc 41
```

The first invocation goes through the scheduler. It reserves a slot on the eligible worker with the lowest ratio of outstanding calls to capacity. The second asks for placement and calls a worker directly. Placement rotates ties and reserves no capacity. The lease lasts at most five seconds, capped by the remaining registration lifetime. The CLI measures it from the start of the placement request and discards a reply that arrives too late. Draining stops new placements, but existing leases may still send requests.

## Choose eligible workers

Configure up to 64 addresses, with capacity 1–32 for shared memory or 1–4096 for remote workers. Capacity tracks only requests routed through this scheduler. Static workers can host different functions.

```json
{
  "listen": "shm://scheduler",
  "nodes": [
    {"address": "shm://a", "capacity": 4, "functions": ["inc", "square"]},
    {"address": "shm://b", "capacity": 2, "functions": ["upper"]}
  ]
}
```

An explicit `functions` array lists up to 32 unique on-demand names. An empty array withdraws the worker from invocation routing. Omission preserves the original assumption that any name is available. Keep static lists synchronized with deployments. Without a build pin the scheduler can choose any eligible replica with that name, even during an update. Stateful deployments require direct worker affinity.

Go clients reuse up to eight idle shared-memory handles per endpoint by default. Each transport retains at most 64 endpoints and evicts the least recently returned pool when a new one arrives. Active calls retain exclusive ownership of their handles. Leave room for direct callers and diagnostics when sizing capacity against the worker's 32-client limit.

For dynamic registration, start with `"nodes":[]`. On each worker set `"scheduler":"shm://scheduler"` or use an HTTPS address with a worker listener. Remote listeners follow the [worker access rules](getting-started.md#remote-access). For remote registration explicitly set `WAS_SCHEDULER_TOKEN` to the scheduler’s admin credential and configure TLS trust in both directions. Keep `heartbeat_ms` below `heartbeat_ttl_ms`. Defaults are 5 and 15 seconds respectively.

Workers advertise callable names and builds at startup, including restored deployments. Any inventory change, even a same-name replacement, prompts an early refresh. Periodic functions are excluded. Publication is asynchronous. Check `nodes` before shifting traffic. With [SPIFFE registration](workload-identity.md#worker-registration), configure identity and capacity on the proxy and let the worker report its functions.

## Pin a build

During a [rolling update](rollouts.md) you can send calls to the old or the new build explicitly. Get both digests from the reviewed deployment receipt or a trusted worker. The following example uses worker A from the introduction.

```sh
info=$(target/was -node shm://a describe inc)
build=$(echo "$info" | jq -er .sha256)
contract=$(echo "$info" | jq -er .contract_sha256)
target/was -node shm://a -build "$build" -contract "$contract" invoke inc 41
```

For scheduler routing, use workers that advertise builds. The static example above only advertises names. To try automatic registration, stop the introductory processes and create these two configurations.

```sh
jq '.nodes=[]' examples/scheduler.json > target/dynamic-router.json
jq '.scheduler="shm://scheduler"' examples/a.json > target/dynamic-a.json
```

Start `target/was-scheduler target/dynamic-router.json` and `target/release/was-node target/dynamic-a.json` in separate terminals. Once `nodes` shows the expected digests under `builds.inc`, try the proxy and a direct lease.

```sh
target/was -node shm://scheduler nodes
target/was -node shm://scheduler -build "$build" -contract "$contract" invoke inc 41
target/was -scheduler shm://scheduler -build "$build" -contract "$contract" invoke inc 41
```

* `-build` requires the SHA-256 of the module bytes. The optional `-contract` also checks the ABI, declared schema, state reuse and periodic mode. Both use 64 lowercase hex digits. These identities exclude the worker-local revision UUID, environment, credentials, resource limits and guest state. Matching digests alone cannot guarantee identical effects.
* Use the flags with `invoke`, `call`, `raw` or `bench`. For HTTP, append `/build/{sha256}` or `/build/{sha256}.{contract_sha256}` to `POST /invoke/{name}`, `POST /raw/{name}` and `GET /place/{name}`. Send the same suffix on **every** direct request, including calls using a cached lease.
* The scheduler selects matching advertisements. The worker checks the selected generation before enqueueing, so a stale lease or inventory cannot silently select a different build. A mismatch returns a marked 404. Calls already admitted can finish on the older generation. A pin cannot start a historical revision.
* A static node can provide a `builds` object keyed by every name in its explicit `functions` list. Each value has `sha256` and `contract_sha256`, as shown by `nodes`. Keep these entries updated manually. Dynamic registrations have the same shape and a 16 KiB limit. Name-only and wildcard inventories are eligible only for unpinned calls.

Upgrade schedulers and proxies before workers, then clients. Older strict registration handlers can reject the added field. Older workers lack the pinned path. Never retry a failed pinned request by stripping the selector.

## Drain and remove a worker

Use the scheduler's administrator connection for changes. The example uses the dynamic setup above.

```sh
target/was -node shm://scheduler drain shm://a
target/was -node shm://scheduler nodes
```

Drain stops new proxy dispatches and lease grants immediately. Poll `nodes` until `routing_drained` is true. This requires `draining`, zero `active` proxy requests and zero `lease_wait_ms`. The timer covers the latest possible outstanding placement, including a conservative five seconds after scheduler startup. Direct calls can still be in flight. Account for direct clients, other schedulers and periodic work separately.

To cancel, use `target/was -node shm://scheduler resume shm://a`. To retire the worker, stop it gracefully after draining. Wait for `stale` to become true, then run `target/was -node shm://scheduler remove-worker shm://a`. Removing a live, undrained or static entry returns 409. Edit the configuration to remove static workers.

The HTTP controls are `POST /nodes/drain` with `{"address":"shm://a","drain":true}` (false to resume) and `POST /nodes/remove` with `{"address":"shm://a"}`. Drains survive heartbeat renewals and gaps, and retain a place in the 64-worker table. They are in memory. Reapply them after scheduler restart. Removal frees the entry and allows future registration. It leaves worker storage intact. The SPIFFE proxy has its own [registration lifecycle](workload-identity.md#worker-registration).

## Overload and retries

* The scheduler returns 404 when every known worker rules out the function. An empty table, stale or draining candidates and lack of capacity can produce 503. A network scheduler accepts at most 512 connections or half its soft descriptor limit, whichever is smaller. It sets a 16 KiB HTTP header limit and admits up to 256 concurrent invocation handlers before reading their bodies. Size lower worker and identity limits for the available memory.
* For synchronous JSON and raw calls, a dial failure or a 404 or 503 with `Was-Admission: rejected` permits trying another worker. A proxy attempts each candidate at most once within its four-second dispatch budget and stops after 64 attempts. The CLI using `-scheduler` can request one replacement excluding the failed address. A lost backend reply produces 502. Traps, unmarked errors and timeouts are final for this attempt. Check side effects before resubmitting.
* Direct calls using `-nodes` hash the function name and bypass this policy. The chosen worker checks any pin and a mismatch ends the call. Worker-specific administration, job and trace requests retain their explicit destination, even after a function is deleted.

## Periodic execution

Set `period_us` and an integer `input` for a periodic function. Each replica runs independently by default. A late release skips subsequent periods through completion and resumes on the original phase. The `rt` class requires `deadline_us` and allows one waiting call per instance. The `best_effort` class allows 32. Both use ordinary OS threads.

For experimental failover, set `"fenced":true` on both workers, give them unique node IDs and use a single coordinator. Inspect `target/was -node shm://scheduler leases`. The worker requests a five-second lease. A local monotonic timer stops future ticks after expiry. The coordinator increments the epoch on each new grant, including takeover at the expiry boundary. A shorter renewal preserves the previous grant until it expires.

**Restart behavior changed.** The coordinator withholds periodic grants on every start, including a cold start. Omitted or zero `lease_grace_ms` selects 5,000 ms. Explicit values must be 5,000–60,000 ms. This window also caps the accepted `ttl_ms` for custom periodic requests. During the window the lease endpoint returns 409. Workers poll for a grant, so the first tick can take longer. On-demand routing remains available.

Before upgrading or reducing the window, stop the old coordinator and account for its longest outstanding grant. If older clients could request 60 seconds, retain a 60-second window or let all old grants expire first. Never run two coordinators for the same schedule. Epochs reset on restart. Neither the window nor a local timer can revoke in-flight effects, fence a partitioned second coordinator or guarantee exactly-once delivery. Enforce ownership at the effect sink before using failover for irreversible actions.

Periodic threads wait for startup validation or live publication before starting their schedule. Failed staging cannot issue a tick. Deleting a periodic function stops new releases even when a metrics reader retains its metadata.

**Upgrade note.** A live deploy to a name configured with `fenced: true` now returns 409, including after deletion. The deployment API cannot establish a replacement lease. Update the worker configuration and restart the replica to change or restore that function. Keep the other replica serving and verify lease ownership during the rollout.

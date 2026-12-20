# SPIFFE workload access

Use one proxy per tenant. Run the proxy and its workers in a private IPC namespace with no worker network listener. Keep shells, the SPIFFE agent socket and IPC access restricted to trusted operators and the processes that need them. Anyone who can reach the worker over shared memory can bypass proxy policy.

Each grant names one workload and lists exact function names for each permitted action. Omitted actions are denied. A grant covers the function across the tenant’s configured workers and later replacements of that function. Keep deployment access separate from routine callers.

| Grant | CLI commands | Access |
| --- | --- | --- |
| `invoke` | `invoke`, `call`, `raw`, `bench` | Synchronous calls through the pool |
| `submit` | `async NAME INPUT` | Queue an integer call |
| `jobs` | `job NAME UUID` | Read this caller’s own results for the function |
| `traces` | `traces NAME`, `logs NAME` | Read recent traces, which may contain outputs. The CLI logs view formats the same records as JSON lines. |
| `deploy` | `deploy NAME MODULE` | Install or replace code |
| `delete` | `delete NAME` | Remove a function |

All actions except `invoke` require `-worker NAME`. Use the name from `shm://NAME`. Requests to that worker never fail over. A deployment changes only that worker. [Standalone storage](recovery.md) preserves changes across restarts and binds the database to the worker name and SPIFFE ID. The proxy exposes no dynamic placement, revision history, rollback, unfiltered trace or log file endpoints.

## Configure the proxy and worker

1. Configure your SPIFFE provider to issue distinct X.509 identities to the proxy, each worker and each client. Give each process access to its local [Workload API](https://spiffe.io/docs/latest/deploying/svids/) Unix socket. Use separate workload selectors so each process can obtain only its assigned identity.
2. Copy [spiffe-proxy.json](../examples/spiffe-proxy.json) to `target/proxy.json` and [spiffe-worker.json](../examples/spiffe-worker.json) to `target/worker.json`. Replace the documentation IP in both files with the proxy’s interface address. Replace the IDs with the assigned IDs and remove unused grants. Specify every allowed client and function explicitly.
3. If any grant permits deployment or deletion, set `spiffe.audit_db` to an absolute path on persistent local storage. Create its parent directory as the proxy user with mode 0700. For a checkout, run `mkdir -p -m 700 target/audit` and use the absolute path to `target/audit/events.db`. In containers, mount a separate persistent directory for each proxy.
4. Set `spiffe.revocations_file` to an absolute path in an operator-controlled directory. For a fresh checkout, use `mkdir -p -m 700 target/policy` and `(umask 077 && set -C && echo '[]' > target/policy/revocations.json)`. Use the absolute path to this file. Preserve existing revocations across restarts.
5. Start the proxy, then the worker in a separate terminal in the same private IPC namespace. Substitute each workload’s socket path.

```sh
SPIFFE_ENDPOINT_SOCKET=unix:///run/spire/sockets/agent.sock \
  target/was-scheduler target/proxy.json
```

```sh
SPIFFE_ENDPOINT_SOCKET=unix:///run/spire/sockets/agent.sock \
  target/release/was-node target/worker.json
```

Leave bearer tokens, anonymous access and file-based TLS settings unset. Restart the proxy to apply grant changes.

## Worker registration

Each proxy node requires a unique `spiffe_id` matching the worker’s `spiffe_registration.id`. The worker pins the proxy’s ID in `proxy_id`. The proxy fixes the shared memory name and capacity. A worker can only renew or drain its own entry. Registration uses outbound mutual TLS. Invocations still use private shared memory.

The proxy excludes workers until registration succeeds. The worker reconnects every `heartbeat_ms` (default 5000, range 500–60000). Set `heartbeat_ttl_ms` on the proxy to at least twice that interval (default 15000). The lease ends at the earlier of the TTL and certificate chain expiry. Each worker has a separate registration slot. All connections still share the listener and descriptor limits.

Registrations include the current on-demand names in `functions` and an associated `builds` map with module and contract digests. A replacement prompts an early refresh even when the name stays the same. A client with the `invoke` grant can [pin a build](placement.md#pin-a-build) from its deployment receipt. The proxy checks the grant for the requested function before selecting matching workers. Explicit worker targets and the other grants are unchanged. Upgrade proxies before workers because earlier proxies can reject unknown registration fields.

A graceful stop requests a drain, which blocks new dispatches. A replacement can register immediately after a confirmed drain. After a crash it must wait for lease expiry. A proxy restart clears all leases. Expect HTTP 503 when no eligible worker is available.

## Limit concurrent requests

The proxy shares one request budget across all workers, connections and routes for its tenant. Set `spiffe.max_in_flight` to a positive integer up to the sum of worker capacities. Omitting it uses that sum. Each grant may set a smaller `max_in_flight` for its workload ID. The example allows two requests across the proxy and one from the routine caller, leaving room for the operator.

Admission happens after identity verification and before reading the body or writing an audit decision. When a limit is reached, the proxy returns HTTP 503 with `Was-Admission: rejected` and skips dispatch. It never waits for a slot. The worker can still refuse work independently.

Limits count active HTTP handlers. An asynchronous submission releases its slot when the submission response finishes. Jobs continue under worker queue and execution limits. Multiple proxy processes have independent budgets.

## Job quotas

For each workload allowed to submit jobs, add an entry under `spiffe_registration.job_quotas` in [spiffe-worker.json](../examples/spiffe-worker.json). Use the same `client` SPIFFE ID as the proxy grant. The proxy checks function permissions. The worker applies one budget per caller across all functions and revisions. Each worker has independent budgets.

| Limit | Meaning |
| --- | --- |
| `max_pending` | Queued and running jobs, from 1 through `max_jobs` |
| `max_jobs` | Pending and completed records combined. The sum across callers cannot exceed 1,024 per worker. |
| `max_result_bytes` | Reserved and retained output bytes, from 4 through 196,608 times `max_jobs`. Record metadata is bounded separately by the record count. |

Before dispatch, the worker reserves 4 bytes for an integer or 196,608 bytes for a payload. A 64 KiB guest output can expand to that size during UTF-8 conversion. On completion the worker charges only the actual result size. Failed jobs without output retain a record and release the byte reservation.

When space is needed, a successful admission evicts the caller’s oldest completed results first. Pending jobs and other callers’ results are protected. A rejected request leaves history intact.

On a durable worker each caller can also have up to `min(max_pending, 32)` requests waiting for the journal writer to begin admission. No pending slot or result bytes are charged until admission. The worker prioritizes completed jobs so their reservations can be released. See [job storage and metrics](recovery.md#asynchronous-jobs).

* HTTP 403 means the caller lacks a grant, has no configured submission budget, or the function’s maximum result cannot fit the budget.
* HTTP 503 with `Was-Admission: rejected` means pending work or a full queue prevented admission. Retry with backoff.
* HTTP 404 on an authorized lookup covers unknown, evicted, wrong-function and other callers’ job IDs.

When upgrading, configure quotas on every SPIFFE worker before enabling submissions. An empty quota list disables submissions. Quota changes require a worker restart. In-memory workers lose their jobs. Durable workers restore records under the submitting caller's identity, trim to the new limits and purge records for callers removed from the quota list. A subsequent grant cannot recover purged results. Direct workers outside SPIFFE mode have a shared 1,024-record history.

## Call from another host

```sh
export SPIFFE_ENDPOINT_SOCKET=unix:///run/spire/sockets/agent.sock
export WAS_SPIFFE_ID=spiffe://example.org/a/caller
export WAS_SPIFFE_SERVER_ID=spiffe://example.org/a/proxy
target/was -node https://192.0.2.10:8443 invoke inc 41
```

Expect output 42. Calling `square` with the same identity returns 403 before dispatch. An unlisted workload or a mismatched server identity fails the TLS handshake. Do not mix these variables with bearer tokens or file-based client credentials.

## Submit and read a job

With the caller identity above, submit to the private worker and poll the same function and worker until the status changes from `queued`.

```sh
id=$(target/was -node https://192.0.2.10:8443 -worker worker async inc 41 | jq -er .job_id)
target/was -node https://192.0.2.10:8443 -worker worker -wait-ms 100 job inc "$id"
```

By default the worker returns the current record immediately. An optional `-wait-ms` from 0 to 1,000 holds a request open while the job is queued. A waiting read occupies a proxy concurrency slot and counts as one audited read when the journal is enabled. Reuse the same worker, caller, function and ID if the result still says `queued`.

A missing grant returns 403. Use the submitting identity to poll. A separate `traces` grant can expose function-wide outputs, so reserve it for trusted operators. Treat an interrupted request as an unknown outcome.

## Manage a deployment

From the operator workload, use the same proxy ID and the operator’s own agent socket. The example grants access to `demo` only.

```sh
export WAS_SPIFFE_ID=spiffe://example.org/a/operator
target/was -node https://192.0.2.10:8443 -worker worker deploy demo target/square.wasm
target/was -node https://192.0.2.10:8443 -worker worker traces demo
target/was -node https://192.0.2.10:8443 -worker worker delete demo
```

## Audit deployments and deletions

With `audit_db` configured, the proxy records deployment, deletion, job-result and trace authorization decisions, including denials. Requests refused at the concurrency limit never reach authorization. Records identify the proxy, caller, action, worker and function. They omit job IDs, headers, credentials, module bytes and response bodies. Invocation and async submission bypass the proxy journal. A durable worker writes its own job records. TLS handshake failures and direct worker access remain outside the proxy journal.

The proxy commits the decision before dispatch and records the result before returning success. HTTP responses include the local row ID in `Was-Audit-Id` once the decision commits. Inspect the database with a read-only SQLite connection.

```sh
sqlite3 -readonly /var/lib/was/audit/events.db   'SELECT id, started_ns, caller, action, worker, function, status, outcome
   FROM audit_events ORDER BY id DESC LIMIT 20;'
```

| Outcome | Meaning |
| --- | --- |
| `denied` | Policy refused the request. |
| `rejected` | Request validation or admission failed, or the worker returned a client error. |
| `applied` | The worker confirmed the change. Persistence depends on the worker's storage configuration. |
| `read` | The worker returned the requested job or trace data. Delivery to the client is unconfirmed. |
| `unknown` | The operation is in progress or its outcome is uncertain. A missing finish time means no result was committed. |

A failed decision write returns 503 without dispatch. A failed result write returns 502 and leaves the decision unresolved. Check worker state before retrying. Restart never replays requests.

### Audit sensitive reads

Job polls, traces and the CLI log view each create a read event in `audit_reads`. Their `Was-Audit-Id` header has the form `read-123`. If the result cannot be recorded, the proxy withholds the response data. A read-only grant on a proxy without `audit_db` retains its existing behavior and produces no journal.

```sh
sqlite3 -readonly /var/lib/was/audit/events.db 'SELECT id, started_ns, caller, action, worker, function, status, outcome
   FROM audit_reads ORDER BY id DESC LIMIT 20;'
```

Budget two synchronous commits per allowed read, including repeated polls of a queued job. Monitor storage growth and allow for these requests holding concurrency permits during journal writes.

### Export and retain proxy audit records

The proxy keeps all records by default. Run `was-scheduler audit-export` locally as the journal owner, including while the proxy serves traffic. Set separate schedules and cutoffs for `changes` (deploy and delete) and `reads` (jobs and traces). The command opens an existing journal and exports only the fields in the inspection queries above plus the proxy ID. The JSON string `audit_id` matches the HTTP header, including the `read-` prefix. Scope IDs to the source journal and its lifetime.

**Before upgrading**, take a backup with SQLite’s backup facility and allow space for a second copy of the change tables and the WAL. The first upgraded proxy start rebuilds older change tables in one transaction so deleting the last record can never recycle its ID. It preserves decisions, pending operations, existing results and the read history. An upgrade failure rolls the transaction back and stops startup. Correct the storage issue before restarting. Export alone never migrates a journal. Pruning legacy change records requires one successful upgrade.

Use absolute paths under private directories with mode 0700. Choose a new output name per page. These examples use a read-only snapshot of changes and an illustrative fixed cutoff for completed reads.

```sh
db=/var/lib/was/audit/events.db
archive=/var/lib/was/archive
mkdir -p -m 700 "$archive"
target/was-scheduler audit-export --stream changes --limit 500 \
  "$db" "$archive/changes-001.jsonl"
target/was-scheduler audit-export --stream reads --before 2026-11-01T00:00:00Z \
  "$db" "$archive/reads-preview-001.jsonl"
```

Add `--prune` **only when ready to remove the exported records**. This command takes a fresh snapshot and writes its own file. It never uses an earlier preview as permission to delete.

```sh
target/was-scheduler audit-export --stream reads --before 2026-11-01T00:00:00Z \
  --prune "$db" "$archive/reads-001.jsonl"
```

* Each call scans up to `--limit` source records in ascending ID order, from 1 to 500 records per page, default 500. The JSON summary gives `scanned`, `exported`, `pruned`, `next_after_id` and `has_more`. While `has_more` is true, use the numeric `next_after_id` as `--after-id` for the same stream and cutoff. A page with no eligible records creates no file. Advance the cursor even on those pages.
* Without a cutoff, exports include unfinished decisions. Pruning requires `--before` with an RFC3339 timestamp no later than now. Both start and finish must precede it. Denials use their decision time. A finalized `unknown` with a finish time is eligible. An unresolved operation remains in the journal even after a crash. Each page has its own snapshot. Restart each scheduled sweep at ID zero so it can pick up late completions.
* The exporter releases its read snapshot before writing. It syncs a private file, publishes it with a hard link that cannot overwrite a destination, then syncs the directory. Use a filesystem supporting those operations. Pruning rechecks all selected records under a short write transaction. A changed record or deletion failure aborts the whole page. This transaction can briefly contend with other audit writes. Reduce the page size under pressure.
* Publication and cleanup are separate. A crash or error can leave both copies, a private staging file or a published file without a success summary. Inspect the journal and archive before retrying with a new filename. Deduplicate archived records by journal and audit ID. Preserve updated outcomes for previously incomplete snapshots.

The proxy uses SQLite WAL with full synchronization. Reclaimed pages can be reused even if the database file stays the same size. Monitor free space and back up the journal independently. Move exports to storage with separate access controls and retention for long-term evidence. Local administrators can alter both copies. Tamper detection and remote archival are still open.

## Revoke access without a restart

The proxy reads `spiffe.revocations_file` at startup and on `SIGHUP`. The file is a JSON array up to 1 MiB. Use a regular file readable by the proxy and writable only by its owner. Omitting the setting disables local revocation.

* A SPIFFE ID blocks that workload across certificate rotations. Blocking the proxy ID stops all access through it.
* A `sha256:` entry blocks a single leaf certificate. Use 64 hexadecimal digits from the SHA-256 digest of its DER bytes. For a PEM file, run `openssl x509 -in leaf.pem -outform DER | openssl dgst -sha256`. A new certificate for the same ID remains eligible unless the ID is also blocked.

For example, set `PROXY_PID` to the running proxy’s PID. Run the following as the policy owner with a single writer. This adds a worker to the list and publishes the change atomically.

```sh
(
  set -eu
  policy=target/policy/revocations.json
  tmp=$(mktemp "$policy.XXXXXX")
  trap 'rm -f "$tmp"' EXIT
  jq -e --arg id 'spiffe://example.org/a/worker' 'if type == "array" then (. + [$id] | unique) else error("invalid policy") end' "$policy" > "$tmp"
  mv "$tmp" "$policy"
  kill -HUP "${PROXY_PID:?set PROXY_PID}"
)
```

Check the proxy log for `SPIFFE revocations reloaded`. Repeat on every proxy that trusts this workload. To restore access, remove the entry and publish the updated list the same way. An empty array clears all blocks.

A revoked peer fails a new handshake. Existing connections receive 403 on protected requests. The proxy checks again at dispatch and invalidates affected worker leases when it loads the policy. Workers must register again after access is restored. Already dispatched work can finish.

A missing or invalid configured file prevents startup. A failed reload denies all access and invalidates leases until a valid reload. File changes alone have no effect until signalled. This policy applies at the proxy. It does not update the issuer, revoke a key at other services or fetch issuer revocation lists.

## Rotation and outages

The worker uses [spiffe-rustls](https://docs.rs/spiffe-rustls/) for registration. The proxy and CLI use [go-spiffe](https://pkg.go.dev/github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig) for mutual TLS and watch the local agent for updated certificates and trust bundles. An agent outage can leave previously issued credentials usable until expiry. Removing an issuer from the proxy's bundle triggers verification on the next request, including requests on existing connections.

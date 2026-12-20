# Recover a standalone worker

Enable this mode when a worker should retain live deployments and asynchronous job records across process restarts. It requires a surviving local disk and a stable worker name. A single worker owns its state directory. Keep the directory on local storage with working file locks and synchronization. Do not mount it into multiple workers.

## Enable storage

Run `make build`. For a local trial, start with a new directory and a separate worker name. Use a persistent location outside the build tree for real deployments.

```sh
mkdir -m 700 target/demo-state
jq -n --arg dir "$PWD/target/demo-state" '{
  node: "demo",
  storage: {directory: $dir, job_ttl_secs: 86400},
  functions: [{name:"calc", module:"target/increment.wasm", class:"best_effort"}]
}' > target/demo.json
target/release/was-node target/demo.json
```

For an existing worker, add the top-level `storage` object to its configuration. The directory must exist and have an absolute path, mode 0700 and the worker's owner. Keep its parent under operator control. Use one directory per tenant and worker. The database, WAL and backups contain plaintext module bytes, function environment values, caller identities and job outputs. Use appropriate volume encryption, access controls and backup retention.

* Without `storage`, each start reads the files in `functions`. Live changes and jobs disappear on exit. Before enabling storage, save the desired code and configuration and drain outstanding work. There is no import from a running in-memory process.
* On first start, the worker prepares and launches every pool before committing all non-fenced seed functions together. If preparation fails, fix the configuration and retry. A partial seed set cannot become active.
* On subsequent starts, the database owns those functions. Keep the original non-fenced seed list unchanged or use an empty list. Editing a module file has no effect. Editing a seed specification causes startup to fail. Use live deployment to update a function. Removing a seed through the CLI persists across restarts.
* [Fenced periodic functions](placement.md#periodic-execution) always come from worker configuration and require the configured scheduler. Keep their source files available. Change them through configuration.
* The worker checks the schema, database integrity, references, module digests, node name and worker SPIFFE ID before serving. Keep the same identity when restoring. A missing database in an initialized directory or an unsupported version stops startup. A new empty directory starts a new worker history, so verify volume mounts before startup.

## Guard a deployment

Use the direct worker address when deploying. For a first installation, `target/was -node shm://demo -create-only deploy extra target/increment.wasm` succeeds only if there is no active function called `extra`. A deleted name can be created again.

For an update, pin the revision you reviewed and check the declared interface in the same request. The following example changes `calc` from increment to square and restores it afterwards.

```sh
rev=$(target/was -node shm://demo describe calc | jq -er .revision)
target/was -node shm://demo -if-revision "$rev" -require-same-interface deploy calc target/square.wasm
target/was -node shm://demo invoke calc 6
target/was -node shm://demo rollback calc "$rev"
```

| CLI flag | Field in the deployment JSON | Check on the worker |
| --- | --- | --- |
| `-create-only` | `"create_only": true` | The name has no active deployment. Incompatible with either replacement flag. |
| `-if-revision UUID` | `"if_revision": "…"` | The active revision matches this worker-local UUID. Requires storage. Rollback can restore an earlier UUID. |
| `-require-same-interface` | `"require_same_interface": true` | The active and candidate ABI, schema, state reuse and trigger mode match exactly. Works with or without storage. |

The worker holds its deployment lock from the checks through activation. An unmet precondition returns HTTP 412 and leaves the active deployment and revision history unchanged. Inspect the active version before retrying. Upgrade workers before using these fields. A lost reply still requires checking the result on the worker.

The interface check covers the scalar `i32` ABI, WIT descriptors including export and field order, and declared `was.schema` metadata on byte modules. Byte modules without a declared schema fail this check. Even an additive schema change can fail. The check cannot verify behavior, deadlines, environment values or external effects. Successful replacement resets guest state. These flags apply only to `deploy`. Without them, callers can replace a function unconditionally. Rollback and deletion retain their existing behavior.

For a module-only update, [preview a rollout](rollouts.md) to preserve each worker’s configuration, verify a canary and [resume after a restart](rollouts.md#reconcile-a-release-in-batches). A regular `deploy` uses the settings supplied with the new deployment and their defaults.

## Deploy and roll back

In a second terminal, save the original revision, replace it, then roll back.

```sh
original=$(target/was -node shm://demo describe calc | jq -er .revision)
target/was -node shm://demo deploy calc target/square.wasm
target/was -node shm://demo invoke calc 6
target/was -node shm://demo revisions calc
target/was -node shm://demo rollback calc "$original"
target/was -node shm://demo invoke calc 6
```

Expect 36 and then 7. Restart the worker with the same configuration to check which revision is active. Each deployment gets a new revision UUID. The worker stores a single copy of each unique module, keyed by SHA-256. A revision includes the immutable specification and refers to its module. Rollback revalidates the old specification and module, prepares a fresh pool and activates the existing UUID. Deletion removes the active mapping. Rollback can still restore a retained revision of a deleted function.

| Operation | Direct worker endpoint |
| --- | --- |
| List in creation order, newest first | `GET /functions/{name}/revisions` |
| Reactivate a revision of the same function | `POST /functions/{name}/rollback/{revision}` |
| Replace the module of a reviewed active revision while preserving its specification | `POST /functions/{name}/replace/{revision}` |

Use private shared memory or a direct TLS connection with `WAS_ADMIN_TOKEN`. These operations are unavailable through the SPIFFE proxy. Local administration bypasses the proxy audit journal. Restrict access to the IPC namespace. Revision history includes the module digest, creation time in Unix milliseconds and active flag. Active revisions are retained. The worker keeps up to 16 revisions per name, subject to a worker-wide limit of 512 inactive revisions. Pruning removes unreferenced modules. Keep a backup for longer retention.

The optional [queue wait limit](getting-started.md#bound-queue-wait) belongs to the revision. Rollback restores it. Existing seeds that omit it keep their original fingerprint. Take a backup before enabling it. Older binaries may reject a stored `max_queue_us` specification or a retained `queue_timeout` job, even after changing the active revision.

The worker compiles, validates and prepares the new pool before committing its bytes, specification and active mapping in one SQLite transaction. It then swaps the in-memory registry before acknowledging the change. Calls that acquired an earlier pool can finish on it. A lost deployment reply leaves the result unknown. Inspect `describe` and `revisions` before retrying. Ordinary synchronous calls use the in-memory registry and never wait for the database lock.

## Asynchronous jobs

```sh
job=$(target/was -node shm://demo async calc 41 | jq -er .job_id)
target/was -node shm://demo -wait-ms 100 job "$job"
```

The worker commits a queued record before dispatch. HTTP 202 means the worker admitted the job. A terminal result becomes visible after the completion transaction commits. The job UUID identifies the record, and `revision` identifies the deployment that accepted it. Invocation numbers and traces are process-local.

The default `job` lookup returns immediately. Set `-wait-ms` from 0 to 1,000 to wait for a pending result on this worker. The HTTP equivalent is `GET /jobs/UUID?wait_ms=100`. The timer bounds the wait for publication. Transport, scheduling and any proxy audit writes take additional time. A timeout returns the current record, which may still be `queued`. Expiry, eviction, caller and function checks apply again when the reader wakes. Requests for an already published result read memory, even during a slow write for a different job.

One journal thread per durable worker processes ready completions before the next admission. It finishes the current transaction first. Direct workers allow 32 waiting admissions. Scoped workers allow up to `min(max_pending, 32)` per caller, separate from the quota for admitted work. The queue holds a reference to the revision selected when the request was validated. A full admission queue returns HTTP 503 with `Was-Admission: rejected` before dispatch. A disconnect after processing begins leaves the outcome uncertain. Do not retry a side effect solely because its reply was lost.

Use `was_job_writer_queue_depth` to check the number of waiting operations. The `was_job_writer_wait_ns` histogram measures time to start processing. The `was_job_writer_work_ns` histogram measures processing through publication or rejection, including SQLite, eviction, dispatch and time descheduled. Both have an `operation` label of `admission` or `completion`. They count work taken off the queue, including cancelled admissions. The writer and these metrics are absent on in-memory workers.

| Observation | Operator action |
| --- | --- |
| `queued` | Poll the worker that accepted the job using the submitting identity. |
| `ok`, `trap`, `invalid_input` or `stopped` | Inspect the terminal record and any output. |
| `queue_timeout` | The worker skipped this job before guest execution. Check queue depth, service time and the revision’s wait limit. Recovery retains the terminal record. |
| `interrupted` | The worker recovered a queued record without a committed outcome. The guest may have run. Check external effects before deciding whether to submit new work. |
| HTTP 404 | Check the worker, caller, function, expiry, quota eviction and backup age. A missing record cannot establish an execution outcome. |
| HTTP 503 after a journal failure | Check the worker log and free disk space. A failed admission write prevents dispatch. A failed post-dispatch write disables that caller's job history until restart. Repair storage and restart to reconcile. |

The journal omits job inputs. Recovery never replays jobs. There is no exactly-once effect guarantee. The worker also does not checkpoint guest memory, mutable globals, traces, periodic progress, proxy leases or connector queues.

`job_ttl_secs` defaults to 86,400 and accepts 1 through 31,536,000. Each terminal record has an absolute `expires_ms` in Unix milliseconds. Keep the host clock accurate. Expired results stop resolving immediately on lookup. Startup removes expired records. Normal eviction can remove records sooner, including on an idle caller's next submission. Expiry is a visibility deadline, with no promise of secure erasure from files or backups. The 1,024-record limit and [caller quotas](workload-identity.md#job-quotas) still apply. Recovery reapplies quotas and deletes records for removed caller partitions.

## When storage fills

Check free capacity on the volume holding the database and WAL. Stop new writes while diagnosing the failure. Keep the database, WAL and lock files together. Never discard the WAL to recover space. After restoring capacity, inspect the active revision and reconcile any uncertain effects before retrying. An admission that failed to commit never entered the worker queue. If a completion failed, restart the worker with its existing state and inspect the affected caller’s history for `interrupted` jobs.

The [storage tests](../runtime/worker/src/storage/tests.rs) cap the number of pages in a temporary SQLite database to induce `SQLITE_FULL`. They check rollback of the module and revision, publication after capacity returns, refusal before dispatch, release of waiting readers on a completion failure and recovery without replay. Run `cargo test --locked --release --bin was-node -- storage::tests::full_`. A database page limit does not simulate failure to extend or synchronize the WAL. Qualify those failures on a disposable bounded filesystem before deployment.

## Back up and restore

The worker uses bundled SQLite with WAL and full synchronization. Back up through the worker binary while the source is running or stopped. The command takes a consistent snapshot, checks it and publishes a standalone file. Use a new destination name each time. Monitor free space for the database, WAL and temporary snapshot. Retention bounds record counts and individual modules, while file size can remain at a previous high-water mark.

```sh
mkdir -m 700 target/demo-backups
target/release/was-node backup "$PWD/target/demo-state" "$PWD/target/demo-backups/demo.db"
mkdir -m 700 target/demo-restored
target/release/was-node restore "$PWD/target/demo-backups/demo.db" "$PWD/target/demo-restored"
jq --arg dir "$PWD/target/demo-restored" '.storage.directory = $dir' target/demo.json > target/restored.json
```

Stop the original worker before starting `target/release/was-node target/restored.json`. Check the expected active revisions, a known invocation and any relevant job IDs before restoring traffic. Restore only trusted snapshots into a new empty private directory. Never copy a live SQLite file on its own or discard its sidecars. Keep the previous directory intact until verification succeeds.

A restore returns the worker to the snapshot time. Later changes are absent, pending records become interrupted, and expiry still uses the original clock deadlines. Protect the current authorization policy, proxy audit journal, TLS configuration and fenced source files separately. Reconcile any subsequent revocations and external effects before allowing access. For a binary downgrade, use a compatible pre-upgrade snapshot and configuration. Automatic schema migration and host failover remain open.

Run `make test-recovery` for the process tests and `make unit` for transaction crash points. See [recovery measurements](../tests/README.md#storage-and-job-latency) for how to compare costs.

## Rehearse a binary upgrade

Keep a trusted previous build in a separate directory containing `was` and `release/was-node`. Both versions need standalone storage, UUID jobs, revision lookup and backup support. Run from the candidate source tree.

```sh
make test-upgrade PREVIOUS_TARGET=/absolute/path/to/previous/target
```

The test uses disposable storage. The previous CLI and worker create a seed, deploy a second revision, complete a job and save a snapshot. The test removes the seed file and starts the candidate against the existing database. It verifies the active revision, invocation output and job, then rolls back the function and publishes a new revision with a queue limit. Finally it restores the original snapshot to a different directory using the previous binaries. The original code and job must still work there. A real rollback to a snapshot loses changes made after that snapshot. Reconcile those writes separately.

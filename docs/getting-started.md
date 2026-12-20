# Using WAS

## Build tools

Use stable Rust with Cargo, Go 1.27.5 with cgo, a native C compiler, Make, CMake, Python 3.9+, Bash, jq, and Clang with the wasm32 backend and wasm-ld. The C++ examples are freestanding. The Go module also supports patched Go 1.26 releases starting at 1.26.12.

On Ubuntu, install the native dependencies with `sudo apt install build-essential cmake clang lld jq`. On macOS, install the command line developer tools and run

```sh
brew install cmake llvm lld jq
export PATH="$(brew --prefix llvm)/bin:$(brew --prefix lld)/bin:$PATH"
```

Run `make build` from the repository root. Set `WASM_CXX` to select a compiler or `WASM_STD=c++2b` with older Clang versions. To install the binaries in `~/.local/bin`, run `bash scripts/install.sh`.

### Upgrading local IPC

Rebuild the worker, CLI, scheduler and connector together. Stop the old local processes before restarting them. Replies now carry the original client port ID in an iceoryx2 user header. The old and new shared-memory layouts are incompatible. For mixed versions, check the [registration upgrade order](placement.md#pin-a-build) before restarting workers.

A timeout or lost reply leaves the execution outcome unknown. Check the effect before retrying a non-idempotent invocation. The transport only reconnects and resends automatically when a reused handle proves the call was never delivered.

If startup reports that it cannot create an IPC node, check available space, inodes and permissions on the metadata filesystem (default `/tmp/iceoryx2`) and shared memory (`/dev/shm` on Linux). In containers, check both the container limits and the backing VM disk. Run with `IOX2_LOG_LEVEL=debug` for details. Keep live endpoints intact while diagnosing the failure.

## Deploy and invoke

Start `target/release/was-node examples/a.json`. In another terminal, try a live update.

```sh
target/was deploy demo target/increment.wasm
target/was invoke demo 6
target/was deploy demo target/square.wasm
target/was invoke demo 6
target/was list
target/was delete demo
```

The output changes from 7 to 36. By default, the worker loads only the functions listed in its JSON on restart. Module paths resolve from the worker’s working directory. Enable [standalone recovery](recovery.md) to preserve live deployments and deletions, inspect revisions and roll back changes.

Use [deployment guards](recovery.md#guard-a-deployment) to create a name only once, check a reviewed revision or require an exact interface match. For example, `target/was -require-same-interface deploy demo target/increment.wasm` checks the current `i32` contract before replacing `demo`.

To keep callers on one build during an update, read `sha256` and `contract_sha256` from `target/was describe inc` and [pin synchronous requests](placement.md#pin-a-build). For a pool of durable workers, [preview a release and apply in batches](rollouts.md).

For asynchronous calls, read the job on the worker that accepted it.

```sh
id=$(target/was -node shm://a async inc 41 | jq -er .job_id)
target/was -node shm://a job "$id"
```

Poll while the status is `queued`. Keep the returned `job_id` as a UUID string. Numeric IDs from earlier builds are no longer accepted. Upgrade the CLI and worker together.

A worker holds up to 1,024 jobs and evicts completed results first. Looking up a job on another worker or after eviction returns HTTP 404. By default a restart clears all jobs. With [storage enabled](recovery.md#asynchronous-jobs), the worker recovers retained results and marks unfinished jobs `interrupted` without replay. A missing or interrupted result leaves execution uncertain. Only retry if the operation is safe to repeat.

## Write a function

For records, arrays and generated input/output schemas, see the [typed Rust example and guest SDK](functions.md).

Run `target/was -lang rust -abi bytes init my-func` to generate a project. The CLI also supports C++ and TinyGo templates. For a prebuilt module, `was pull` accepts HTTPS URLs and `oci://registry/repository:tag`. It checks the Wasm module or component header and verifies the selected OCI layer against its manifest digest. Use trusted sources.

* [Integer functions](../examples/increment.cpp) export `run(i32) -> i32`.
* [Byte functions](../examples/upper.cpp) export memory, `alloc(i32) -> i32` and `run_bytes(i32, i32) -> i64`. Pack the output pointer in the high 32 bits and length in the low 32 bits. Optional `dealloc(i32, i32)` releases the input. The JSON API uses strings and limits payloads to 64 KiB.
* The `was::env_get` import requires `"capabilities":["env"]` and reads the configured `env` map.

Each worker supports 32 functions and 128 execution slots. Set `concurrency` from 1 to 16 per on-demand function. The default fuel allowance is one million units per call. Linear memory is limited to 16 MiB per instance.

Replacement can temporarily use 16 additional slots. The worker reserves slots before compilation and releases them when the corresponding threads exit. This includes WIT components between calls and older generations still serving admitted work. A deployment exceeding the active limit returns 409. If older generations occupy the remaining staging slots, deployment returns 503 and the active version stays available. Wait for those calls to drain before trying the deployment again.

A full queue returns 503. Retry only when delivery failed before dispatch or the response explicitly marks admission as rejected. A timed-out call may still finish.

## Bound queue wait

For on-demand work that loses value if it starts late, set a positive `max_queue_us` in the function specification or on deployment.

```sh
target/was -class rt -deadline-us 10000 -max-queue-us 5000 deploy demo target/increment.wasm
target/was describe demo
```

Here the worker skips a call if it has waited at least 5 ms when an execution slot picks it up. It measures the 10 ms deadline separately across waiting and execution. Omitting the queue limit preserves normal execution regardless of queue age. Repeat the flag on replacement. Periodic functions reject this setting.

The worker uses a monotonic clock per queue. Each pipeline stage has its own wait. For durable jobs the wait starts after the admission commit. This policy cannot interrupt a running guest, free a queued slot early or bound transport, scheduler or storage delays. An expired call leaves guest state unchanged. It produces `queue_timeout` with zero execution time, HTTP 504 for synchronous callers or a terminal job record. Do not automatically replay a 504. An earlier pipeline stage may have run and other timeouts can leave the outcome unknown.

Monitor `was_queue_timeouts_total` alongside `was_deadline_misses_total` and `was_rejected_total`. Queue expirations count toward `was_invocations_total` and latency histograms. They are separate from rejections before enqueue. The fixed-rate client counts 504 responses and timed-out jobs under `timeout`. Its success percentiles exclude them.

## Guest state

By default, every call starts from a fresh Wasmtime store. This covers linear memory, tables, mutable globals and dropped segments. The worker shares compiled code and resolves imports at deployment. The same rules apply to queued jobs, pipelines, events and periodic calls.

A core worker sends the result to the waiting handler and prepares a fresh instance before its next job. A reset failure increments `was_reset_failures_total`. The worker attempts fresh instantiation on the next job and never reuses a spent instance. If construction still fails, the invocation fails.

**Migration from earlier workers.** Audit guests that cache values or carry counters between calls. Move durable state to external storage. For intentional in-memory reuse on one worker, set `"stateful": true` in the function configuration or deployment request, or run

```sh
target/was -stateful deploy counter counter.wasm
target/was describe counter
```

Only core modules with concurrency 1 support reuse. Every caller of that deployment shares the same guest state. Never share a stateful deployment across trust boundaries. A successful guest call keeps its state even if the caller times out. A trap, failed cleanup, fuel exhaustion or epoch interruption discards the entire instance, including earlier successful writes. External effects may already have occurred.

State is local to one worker. Replacement, deletion or restart loses it. A failed replacement leaves the active deployment unchanged. Specify the flag again on each deployment. WIT components always start fresh. The updated CLI sends the state policy explicitly, so upgrade workers before deploying with it.

## Send events

```sh
printf 'one\ntwo\n' | target/was-connector -target shm://a -function upper
target/was-connector -broker redis -broker-addr 127.0.0.1:6379 -topic jobs -group workers -target shm://a -function upper
```

See [connector quick starts](connectors.md) or run `target/was-connector --help`. Kafka reads one configured partition. Kafka and RabbitMQ require concurrency 1. Provision the source and dead-letter destinations before use. Make handlers idempotent because a broker may redeliver after an acknowledgement failure. Byte guests can opt into [stable event IDs](connectors.md#stable-event-identity-and-acknowledgement) on Redis, Kafka, RabbitMQ and durable HTTP queues.

For remote RabbitMQ, use `-broker-addr amqps://host:5671` and set `WAS_AMQP_PASS` in the environment. The password flag has been removed. For Redis with `WAS_REDIS_PASSWORD`, use `rediss://host:6379`. Both clients use system trust roots and require TLS 1.3 for these connections. Plaintext credentials are allowed only on loopback IPs.

An HTTP webhook outside loopback requires `WAS_BROKER_AUTH_TOKEN`, `WAS_BROKER_TLS_CERT` and `WAS_BROKER_TLS_KEY`. Set `WAS_BROKER_TLS_CLIENT_CA` to require client certificates too.

Webhooks use memory by default. Enable [durable webhooks](connectors.md#durable-webhooks) with `-queue-dir` to retain events, deduplicate publisher retries and review interrupted calls after restart. With authentication enabled, set a distinct `WAS_BROKER_ADMIN_TOKEN` for queue inspection, discard and redrive.

Cron accepts five fields or `@every 250ms` (minimum 10 ms). Both day fields must match. Use 0–6 for weekday ranges. A standalone 7 also means Sunday.

## Inspect a worker

```sh
target/was metrics
target/was traces | jq '.[] | select(.function=="inc")'
target/was logs inc
```

Traces retain up to 256 samples per function and can include outputs. The CLI log view reads traces. To stream JSON records from the worker, set `WAS_LOG=json` for stderr or `WAS_LOG_FILE` for a file. Watch `was_log_drops_total` for lost records.

To send execution spans and redacted guest log events to a local collector, enable [OTLP export](telemetry.md). The export queue is independent of local log output.

## Remote access

For per-function access by workload identity, see [SPIFFE workload access](workload-identity.md). The following setup uses bearer tokens and file-based TLS.

Local shared memory trusts its clients, including deployment requests. Restrict access to the IPC namespace.

**Worker host.** Run `make build`, copy `examples/a.json` to `target/remote.json` and merge the fields below into the top-level object. Keep the existing node and function definitions. Replace the documentation address with an interface IP covered by the server certificate. Restrict the listening port to intended callers.

```json
{
  "listen": "192.0.2.10:8081",
  "tls_cert": "/path/server.crt",
  "tls_key": "/path/server.key",
  "tls_client_ca": "/path/client-ca.crt"
}
```

Set `WAS_AUTH_TOKEN` on both the service and the calling client. Set a separate `WAS_ADMIN_TOKEN` on the service and on deployment clients to enable remote updates. The service also accepts admin credentials for ordinary calls. The CLI selects each token independently. Bearer credentials require TLS. Health checks skip the bearer check, but `tls_client_ca` requires a client certificate on every route.

Without credentials the listener refuses to start. For isolated tests only, set `"allow_anonymous":true` and omit the tokens. This exposes invocation, metrics and traces to reachable clients. Remote administration stays disabled. Omitting all TLS fields in this mode enables plaintext HTTP.

Start the service with `target/release/was-node target/remote.json`.

**Client host.** Build the CLI with `make cli`. Export the same data token through your secret manager. Set paths for the server trust root and the client certificate and key. Replace the example address with the worker IP.

```sh
WAS_TLS_CA=/path/server-ca.crt WAS_TLS_CERT=/path/client.crt WAS_TLS_KEY=/path/client.key \
  target/was -node https://192.0.2.10:8081 invoke inc 41
```

Expect `output` to equal 42. Add `-trace` before `invoke` and use the same credentials for `traces` to correlate the call.

See the [container example](../docker/README.md) and [experimental placement notes](placement.md).

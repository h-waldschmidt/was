# Production readiness and backlog

WAS currently suits trusted functions on an isolated network. The decisions below describe the target architecture. Core modules and WIT components start fresh by default. [State reuse](getting-started.md#guest-state) is an explicit core module option.

## Agreed direction

* **Standalone first.** Recover from process crashes and restarts on one host. Keep Rust, Wasmtime, Go and iceoryx2. The first release assumes the host and local storage survive. Plan complete host failover separately.
* **Stateless by default.** Keep each invocation isolated by default. Preserve state only for single-instance core deployments that explicitly request it, and discard every failed instance.
* **SPIFFE from the start.** Use SPIFFE for workload identity in the first identity implementation. Use OpenID Connect for human users. Keep authorization scoped to tenant, function and action.
* **Mutually untrusted code is a conditional goal.** Set an overhead budget from the baseline before choosing a sandbox. Require both isolation evidence and acceptable performance. If either falls short, keep the supported deployment limited to trusted code.
* **Kubernetes is optional.** Preserve standalone installation. Evaluate individual reusable components and a small cluster before deciding whether to support a full Kubernetes deployment.

## Development milestones

The standalone baseline is complete for current feature development. Keep the existing regression checks in CI. Reopen a completed milestone for a reproducible defect, a material change to its code path or a release on specific hardware. The [release checks](#release-qualification) below have their own acceptance criteria.

| Delivered | Scope and evidence |
| --- | --- |
| Latency and admission | [Paired runs](performance.md#binary-payloads-and-placement) on macOS and WSL2, checked integer, binary and WIT calls, [continuous overload and recovery](performance.md#recovery-on-a-continuous-schedule), fixed budgets, queue bounds and [optional expiry](getting-started.md#bound-queue-wait). |
| Guest state | Fresh core and WIT instances by default, opt-in single-instance core state, reset after traps and fuel exhaustion. [Guest state](getting-started.md#guest-state) |
| Workload isolation | [Private worker pools](../docker/README.md#isolated-workers), [neighbor pressure](performance.md#neighbor-under-resource-pressure), [SPIFFE grants](workload-identity.md), live revocation, per-caller quotas, worker registration, audit export and retention. Trusted code only. |
| Standalone recovery | [SQLite revisions, job history, rollback and restore](recovery.md), crash and full-database tests, bounded writer and [upgrade rehearsal](recovery.md#rehearse-a-binary-upgrade). Requires a surviving local disk. |
| Event delivery | [Stable identities](connectors.md#stable-event-identity-and-acknowledgement) on Redis, Kafka, RabbitMQ and [persistent webhooks](connectors.md#durable-webhooks). HTTP crash tests cover recovery of waiting events, uncertain outcomes and manual redrive. |
| Placement | [Build and contract selection](placement.md#pin-a-build) for direct calls, leased placement and proxy requests. Workers check the active generation before admission. Mixed deployments, stale inventory, name-only advertisements and rollback are covered by `make test-routing`. See [measured pinning costs](performance.md#cost-of-pinning-a-build). |
| Worker retirement | [Drain, resume and guarded removal](placement.md#drain-and-remove-a-worker) account for proxy calls and outstanding placement leases. Operator drains are local to the scheduler process. |
| Standalone releases | [Canary rollouts and replica reconciliation](rollouts.md) for existing durable workers. Reviewed previews bind per-worker revisions, contract, capacity and probe. `make test-rollout` covers partial batches, CLI and worker restart, unrelated changes, repeated application and rollback. |
| Developer interfaces | [Conditional deployments](recovery.md#guard-a-deployment), exact WIT and declared core schema comparison, [trace IDs and log levels](functions.md#trace-and-log-a-call) in the Rust core template. |
| Telemetry | [Bounded OTLP/HTTP export](telemetry.md) to a tenant-local collector. Redacted guest events and execution spans use a dedicated exporter. `make test-otlp` covers partial acceptance, isolation, stalls, accounting, recovery and shutdown. [Local measurements](performance.md#telemetry-export) include healthy and blocked receivers. |

## Next feature work

1. **Measure event delivery.** Trace broker delivery through guest admission under steady load and during reconnects. Record processing latency separately from queue delay and redelivery. Start with the existing Redis, RabbitMQ and Kafka adapters.
2. **Add operator identity.** Implement the agreed OpenID Connect path for human users. Separate operator actions from workload grants and record changes in the audit trail.
3. **Expand broker recovery.** Exercise Kafka consumer groups and rebalance recovery, including interrupted acknowledgements. Verify ownership changes and duplicate handling with a real effect sink.

## Release qualification

These checks determine the supported release envelope. Feature development can proceed while dedicated hardware, live identity infrastructure and deployment-specific effect sinks are unavailable.

* **Isolation and identity.** Exercise cgroup OOM recovery, CPU isolation, credential rotation and authority outages under load with live SPIRE. Verify off-host audit archival and tamper detection. Keep mutually untrusted execution conditional on a separate threat review and overhead budget.
* **Storage.** Qualify supported upgrade pairs, WAL and filesystem failures, restore time and latency under concurrent writes. Verify backup procedures with actual retained data.
* **Events and failover.** Test real effect sinks and manual broker redrive through outages. Require obsolete periodic owners to be rejected at the effect sink during partitions and mixed-version deployments.
* **Operations.** Verify dependency advisories, image contents, artifact provenance, trace redaction, alerts, loss of telemetry sinks and prolonged mixed load. Publish tested configurations, limits and a recovery runbook.

### Dedicated Linux baseline

The [engineering review and local measurements](performance.md) cover the direct shared-memory regression, proxy and lease paths, capacity limits and recovery. The [paired runner](../tests/README.md#compare-release-builds) compares two builds with the same guests. The [macOS and WSL2 results](performance.md#binary-payloads-and-placement) include 4 KiB and 48 KiB calls, CPU, peak RSS and incomplete arrivals. Faster large calls still show long delays at the tail. Dedicated Linux measurements remain open.

1. Repeat three paired 10,000-call release runs per route on a dedicated Linux host. Include `make perf-payload` with the integer and WIT routes. Record CPU placement, build, container limits, TLS mode, idle CPU, wakeups and the first call after idle. Compare warm p99 and p99.9 at equal completion rates.
2. Run `make -s perf-state RATE=3000` with ordinary client attachment, then repeat with `python3 tests/state_cost.py --rate 3000 --preconnect`. Separate skipped starts, worker rejections and proxy rejections. Compare the process counters and queue samples from `tests/mixed.py --sample-ms 20` with OS scheduling traces. A scrape cannot establish the exact order of a thread wakeup and a queue spike.
3. Keep the checked WIT JSON and MessagePack vectors in every PR comparison. [Continuous recovery measurements](performance.md#recovery-on-a-continuous-schedule) now cover direct, proxied and mutual TLS traffic. A separate two-tenant test measures a neighbor during overload. Repeat the [TLS rate sweep](performance.md#slow-guest-under-mutual-tls) on dedicated Linux CPUs. Trace delayed starts and deadline misses at 100/s and worker refusals at 1,000/s. Compare [fixed latency budgets](../tests/README.md#fixed-latency-budgets) with relative recovery. Agree on per-route targets before requiring a pass.
4. Repeat the [matched job rates](performance.md#matched-job-rates) on a dedicated Linux host. Start with `make -s perf-isolation RATE=3000 JOB_RATE=1000`. Then run `python3 tests/isolation_cost.py --mode separate --placement shared split` on at least five allowed CPUs. Repeat with `--ipc-timing` to correlate [individual slow calls](performance.md#where-slow-calls-spent-time) with OS scheduling, IPC wakes, the job writer histograms and WAL synchronization. [VM runs](performance.md#linux-vm-cpu-placement) still exceeded 10 ms at p99.9, even in a quiet control. Keep the spin budget unchanged until scheduling and transport effects can be distinguished.

**Exit criterion.** A repeatable report shows the cost of each route and what happens under overload. Agree on per-route budgets at a specified rate, payload and CPU allocation before trading CPU for lower latency.

### Flag performance regressions on pull requests

[Local verification](../tests/README.md#local-verification) checks short reports on both hosts. Use a separate base checkout for the full Linux comparison. A [calibration test](../tests/test_performance.py) slows a single MessagePack route while the others improve. Treat timing warnings as advisory until repeated identical builds establish the false alarm rate. Require passing local checks for the reviewed commit before merging.

Before requiring a passing check, compare identical builds to measure false alarms, then deliberately slow one route and verify the warning names it even when other routes improve. Record p99.9 and saturation curves separately on controlled hardware.

## Component choices and validation

Use maintained authentication and cryptography libraries throughout. For other custom code, require a reproducible advantage and equivalent correctness tests.

| Area | Starting point | Decision test |
| --- | --- | --- |
| Isolation | Compare trusted execution with separate worker processes, private IPC namespaces and OS resource limits per tenant. Include a stronger sandbox if the threat review requires it. | On identical hardware and load, compare cold starts, warm p99/p99.9, throughput, CPU and memory per tenant. Test cross-tenant access, traps and resource exhaustion. Review the boundary before enabling untrusted guests. |
| Identity | The CLI and invocation proxy use go-spiffe for X.509 identities and trust bundles. Workers use spiffe-rustls for registration. Qualify deployment with a live SPIRE agent. Keep workload credentials outside guest access. | Test rotation during traffic, expiry, issuer outages and unauthorized peers. Measure handshake and reused-connection latency separately. |
| Recovery | Worker-local SQLite stores version metadata and module bytes by digest in one transaction. | Repeat local crash recovery and restore at capacity. For host failover, evaluate PostgreSQL and replicated object storage, then test loss of a host during deployment. |
| Kafka | The franz-go adapter uses manual partition ownership and confirmed offsets. Redis, RabbitMQ, ZeroMQ, SSE and cron use libraries. | Benchmark delivery-to-invocation latency. Add broker identity, real transaction isolation tests and consumer-group rebalance recovery before scaling consumers. |

## Interfaces and observability

* [WIT components](functions.md) now run in the worker with deployment-time inspection, JSON and MessagePack. Keep fresh instantiation on demand. In three alternating local runs of 10,000 serial JSON calls, preparing the next instance after each reply reduced median execution time but barely changed direct round trips (88.9 vs 88.7 µs). Direct p99 varied more with early preparation. Profile conversion allocations and compare MessagePack under concurrent load before revisiting this choice. Exact interface comparison is available on deployment. Define version compatibility rules before permitting nonidentical schemas in a guarded rollout. Bound variable-length data before adding lists and strings.
* Core guests can read the current trace ID and emit structured log levels. Measure the effect of formatting, filtering and allocation under sustained load before changing the logger. Keep all sink I/O off worker threads.
* Qualify the [worker exporter](telemetry.md) with a deployed OpenTelemetry Collector, Loki and Tempo. Verify collector access controls, retention, tenant boundaries, clock offsets and drops under sustained load. Keep Prometheus for aggregate metrics. Add upstream parent span propagation before depending on complete distributed traces.
* Compare the iceoryx2 network bridge with the current cross-host transport. Keep external Zenoh subscriptions separate from worker-to-worker messaging. Review BlazingMQ gateway usage before deciding whether to maintain it.

## Kubernetes evaluation

1. Keep pod placement separate from per-invocation routing and admission. Measure standalone WAS first. For individual libraries such as Kubernetes work queues, check dependency cost and whether they work without a cluster. Keep only those that simplify a concrete control-plane task.
2. Build a small, reproducible learning exercise on a local cluster. Deploy a worker, roll out a revision, drain it and observe recovery. Evaluate HPA or KEDA for scaling and Leases for coordination. Keep cluster API calls outside the invocation path.
3. Compare the same workload with standalone WAS. Record idle and loaded CPU, memory including the control plane, startup time, p99.9, recovery time and operator steps. Use the results to decide whether the extra machinery pays for itself.
4. Qualify host failover later on independent hosts. Verify replicated state, routing recovery and fencing of stale owners during partitions before claiming resilience to host loss.

## Independent experiments

* **Logging.** Compare the existing async logger with [Quill](https://github.com/odygrd/quill). Wrap its C++ API in a small C interface and generate Rust bindings with bindgen. Use identical records, sinks and concurrency. Measure producer time, invocation p99.9, CPU, drops, shutdown flush and build complexity. Keep durable audit records separate.
* **Runtime and transport.** Compare optional WAMR and Wasmtime on the same guests and limits. Profile copying and network time before adding another protocol. Check TinyGo templates, local verification and optional WASI paths separately. Dedicated Linux timing tests and physical cross-host tests can follow the portable suite.

## Before public release

* Decide on open-source licensing and review dependency and distribution terms, including generated templates, native libraries and container images. Resolve ownership and contribution policy before publishing. No license has been selected in this plan.
* Explore paid managed hosting, operational support and training as possible side-business models. Estimate infrastructure and support costs before committing to a service level. Keep this independent of the runtime design.
* Revisit an organization with separate runtime, tooling and SDK repositories when the IPC ABI, published artifacts and cross-version tests are ready. See the [engineering guidelines](engineering.md).

## Operating limits

* Keep the optional `WAS_AOT_CACHE_DIR` private to the worker in a trusted directory tree. Cached artifacts contain native code. File ownership and mode checks cannot authenticate code written by another process with the same UID.
* HTTP queues and dead letters are volatile unless the connector uses its own private `-queue-dir`. Kafka consumption is single-partition. The BMQ adapter expects a JSON gateway. The broker suite covers Redis, RabbitMQ and Redpanda.
* Limit message size on the broker. Client libraries decode deliveries before the dispatcher enforces 64 KiB for byte inputs and 512 KiB for integer requests. Keep transports without TLS on isolated networks.
* Monitor queue refusals, queue timeouts, traps, deadline misses, dropped traces and dropped logs. The trace ring and async logger are lossy. Neither provides a durable audit trail.
* The default worker uses Wasmtime. The optional WAMR and WASI implementations have separate code paths and tests. The worker configuration does not select them.

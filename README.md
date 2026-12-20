# WAS

WAS stands for **WebAssembly as a Service**. It runs WebAssembly functions with Wasmtime. The goal is low, predictable latency from the caller’s perspective, including time spent waiting for a worker.

Local clients use shared memory. Remote clients use HTTP/1.1 over TLS 1.3. The isolated Docker example allows anonymous HTTP. You can invoke a function directly, chain calls, or feed it events from a queue.

WAS is experimental. Deployments and job results live in memory by default. Enable [standalone recovery](docs/recovery.md) to retain them on local disk and roll back deployments. Functions start with clean state by default. Core modules can [opt in to state reuse](docs/getting-started.md#guest-state). Deadlines carry no hard real-time guarantee.

The [scheduler](docs/placement.md) routes by function name. During a rollout, callers can [pin a module and contract](docs/placement.md#pin-a-build) through the proxy or on a direct connection. For work with a short useful lifetime, [set a queue wait limit](docs/getting-started.md#bound-queue-wait) to skip expired calls before guest execution.

Use [deployment guards](docs/recovery.md#guard-a-deployment) to prevent stale releases or incompatible replacements. [Preview a canary rollout](docs/rollouts.md) to update workers in order, verify each one and [resume in batches](docs/rollouts.md#reconcile-a-release-in-batches). The connector can [persist webhooks](docs/connectors.md#durable-webhooks) and hold interrupted deliveries for review. Rust core guests can [read trace IDs and emit leveled logs](docs/functions.md#trace-and-log-a-call).

## Docker quick start

```sh
docker compose -f docker/compose.yaml --profile tools build
docker compose -f docker/compose.yaml up -d
docker compose -f docker/compose.yaml run --rm cli -node worker-a:8081 invoke inc 41
docker compose -f docker/compose.yaml down -v
```

The example returns `42` over an internal Docker network. [Docker setup](docker/README.md)

## Local binaries

From the repository root, [install the build tools](docs/getting-started.md#build-tools) and start the example worker.

```sh
make build
target/release/was-node examples/a.json
```

In a second terminal, run these commands from the same directory.

```sh
target/was invoke inc 41
target/was call upper "hello"
target/was pipeline inc,square 5
```

The JSON results contain `42`, `HELLO`, and `36` respectively. The worker listens on `shm://a` and opens no network port.

[Build a WIT function](examples/sensor-summary/) · [Generate a Rust guest](docs/functions.md) · [Connect an event source](docs/connectors.md) · [Run across hosts](docs/getting-started.md#remote-access)

## Test and measure

| Command | What it runs |
| --- | --- |
| `make test` | Unit, local end-to-end, rollout, crash recovery and restore tests |
| `make test-rollout` | Check canary failures, slot budgets, restart, reconciliation and rollback |
| `make test-routing` | Route across mixed builds, reject stale placements and retire a drained worker |
| `make test-otlp` | Check redacted logs, spans, tenant separation and collector failures |
| `make perf-otlp` | Measure direct latency, worker resources and record loss during collector stalls |
| `make test-webhooks` | Kill and restart a connector with queued and in-flight work, then inspect and redrive a dead letter |
| `make test-sensor` | Deploy WIT components and invoke them with JSON and MessagePack |
| `make perf` | Warm calls over shared memory |
| `make perf-payload` | Checked 4 KiB and 48 KiB binary calls through direct and proxied shared memory |
| `make perf-sensor` | Checked WIT records over JSON and MessagePack |
| `make perf-recovery` | Synchronous calls and job latency with and without durable storage |
| `make perf-isolation` | Foreground latency during a fixed stream of jobs on the same worker or another local worker |
| `make perf-mixed` | Five concurrent workloads during replacement, overload and recovery |
| `make perf-burst` | [Continuous mixed load](tests/README.md#continuous-recovery) with the same clients across rate changes |
| `make docker-perf-burst` | Continuous mixed load over mutual TLS between containers |
| `make docker-e2e` | HTTP, mutual TLS and event delivery between containers |
| `make test-tenants` | Isolation and neighbor latency during bursts, CPU and memory pressure, and worker failure |
| `make docker-perf` | Warm calls across a Docker bridge |

The benchmarks report client round trip in nanoseconds. JSON responses also carry queueing and execution times. Compare tail latency on the same hardware under the same load, including the [outcomes of skipped and refused calls](tests/README.md#fixed-rate-traffic-and-memory).

## Monitoring

[Start Grafana and Prometheus](monitoring/README.md) or use `target/was -trace invoke inc 41` to correlate a call with `target/was traces`. Optionally [export spans and redacted guest logs](docs/telemetry.md) to a local OpenTelemetry Collector. These captures show two local test workers under changing load.

![Grafana showing worker health, throughput and execution times](monitoring/grafana.png)
![Grafana showing missed deadlines, skipped releases, traps and rejections](monitoring/failures.png)

[Usage](docs/getting-started.md) · [Testing](tests/README.md) · [Engineering](docs/engineering.md) · [Measurements](docs/performance.md) · [Roadmap](docs/readiness.md)

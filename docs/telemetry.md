# Export worker telemetry

WAS can send execution spans and redacted core guest log events to a local OpenTelemetry Collector. Export is optional and lossy. Use [the audit journal](workload-identity.md) for accountability.

## Enable export

Configure a collector in the worker's private network namespace with an [OTLP/HTTP JSON receiver](https://opentelemetry.io/docs/specs/otlp/) on loopback. Enable both the traces and logs pipelines. The example uses port 4318.

```sh
make build
WAS_OTLP_ADDR=127.0.0.1:4318 WAS_OTLP_TENANT=north \
  target/release/was-node examples/a.json
```

In another terminal, generate a traced call and check the counters.

```sh
target/was -node shm://a -trace invoke inc 41
target/was -node shm://a metrics | grep '^was_export_'
```

The example generates spans, including periodic ticks. To generate a guest warning, use the [structured guest example](functions.md#trace-and-log-a-call). The collector receives spans at `/v1/traces` and logs at `/v1/logs`. A successful acknowledgement increments `was_export_sent_total`. A missing collector leaves invocation available and increments failure and drop counters.

* Set both environment variables or omit both. A partial configuration fails startup. The address must be a numeric loopback IP and nonzero port, such as `[::1]:4318`. A tenant name is 1–64 ASCII letters, digits, underscores, dots or hyphens, excluding `.` and `..`.
* Use one tenant per worker, a private receiver per tenant and separate access controls in the destination. The tenant name is a resource label. It cannot authenticate an exporter or restrict queries. Loopback delivery uses plaintext HTTP. Keep the receiver private and configure authenticated forwarding at the collector.
* With export disabled, the worker creates no export thread, connection or event queue. Existing local logging and trace history work independently.

## Data sent

Each worker process sets `service.name` to `was-node`, `service.namespace` to the configured tenant, `service.instance.id` to a new process UUID and `was.node` to the worker name. Each invocation has a worker-local `was.invocation.id`.

* A span covers queue release through execution completion, including queue expiry or a guest failure. The span name is the function. Attributes include status, execution duration in nanoseconds and the deadline flag. Each executed pipeline stage, asynchronous invocation and periodic tick has its own span. Requests rejected before admission produce no execution span.
* Guest logs include level, function, invocation ID and time. `WAS_GUEST_LOG_LEVEL` filters them. The body is always `[redacted]`. The queue excludes guest text, inputs, outputs, credentials and environment values. Local JSON logging can still include full guest messages and the trace ring can include outputs.
* A valid W3C `traceparent` supplies the trace ID and the upstream `parentSpanId` for direct calls, pipeline stages and asynchronous jobs. Each execution gets its own span ID. With no valid parent the exporter creates a root span and matching guest log IDs. Those generated IDs stay local to export.
* Span timing uses monotonic worker timestamps anchored to wall time at startup. Compare elapsed times within a worker. Cross-host timing depends on clock synchronization.

## Outages and capacity

A worker offers fixed-size records to one 1,024-entry queue without waiting. The exporter collects up to 128 records, allowing 2 ms for a batch to fill when the queue is short. One background thread formats records and reuses an HTTP connection. Each request has a 200 ms timeout including connection setup and a 16 KiB response body limit. A failed request starts a 250 ms cooldown for that signal. A partial acknowledgement counts only the accepted records as sent.

The worker never retries an uncertain batch. New records can be dropped on a full queue, during a cooldown or after shutdown. The exporter tries one final batch on orderly exit and leaves any remaining backlog behind. A collector may have received a request whose acknowledgement was lost.

| Metric | Interpretation |
| --- | --- |
| `was_export_queue_depth`, `was_export_queue_capacity` | Records waiting for the exporter, excluding its current batch |
| `was_export_sent_total` | Records acknowledged by the receiver |
| `was_export_queue_drops_total` | New records refused by the local queue |
| `was_export_collector_drops_total` | Records rejected, skipped during cooldown or left unconfirmed by a failed request |
| `was_export_failures_total` | Failed requests, including timeouts and malformed responses |

Counters split by `signal` (`logs` or `spans`) and node. Trace and invocation IDs never appear as metric labels. Local JSON log drops use `was_log_drops_total` separately. Use `make test-otlp` to exercise failures and `make -s perf-otlp SAMPLES=10000` to compare [latency and loss](performance.md#telemetry-export) with export disabled, healthy and blocked.

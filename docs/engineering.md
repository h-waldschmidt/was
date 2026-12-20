# Engineering guidelines

## Release standard

Fix the cause of a failure across every affected entry point. Include a regression test that fails on the previous behavior. Define failure and recovery behavior, document migration, and verify the deployable build. Reject unsupported configurations explicitly. Keep incomplete implementations and experimental alternatives out of the shipping path.

Treat stability and caller latency as release criteria. Compare the same workload before and after a change, alternating builds on the same host. Include direct and proxied calls, tail latency, saturation and resource costs. Account for work moved past the reply in throughput and queueing measurements. Keep an optimization only when the end-to-end benefit justifies the complexity. Record any cost required for correctness or isolation.

## Code boundaries

* `runtime/worker` owns guest execution, admission, telemetry and worker endpoints. `runtime/ipc` is a separate crate because both the Rust worker and Go tools link it.
* [Telemetry export](telemetry.md) has its own queue and OS thread. Keep `telemetry/export.rs` limited to fixed-size events, backpressure handling and metrics. Keep serialization and collector I/O in `telemetry/export/otlp.rs`. Never enqueue a whole sample or guest message for this exporter. Both can contain private data.
* `control/cmd` holds the CLI, placement service and event connector as peer executables. Shared Go packages live under `control/internal`. Connector delivery runs on the event path, so measure it independently of administration.
* The connector owns the [webhook queue](connectors.md#durable-webhooks) in its own directory. Keep transactions short and release them before worker calls. [Rollout](rollouts.md) planning, operator-driven reconciliation and probes belong to the CLI. The worker enforces deployment preconditions, retains the specification and publishes revisions locally. Neither path adds a storage lookup to synchronous guest calls.
* `runtime/worker/src/artifact.rs` computes the module and contract digests once per generation. The contract hashes compact UTF-8 JSON `["was-contract-v1",abi,schema_or_null,stateful,periodic]` with sorted object keys and preserved array order. Keep the Go selector in `control/internal/artifact` consistent with the worker. Pin and enqueue against the same generation to prevent a race with replacement.
* In `control/cmd/was-scheduler`, keep listener setup in `main.go`, membership changes in `membership.go` and authenticated renewal in `registration.go`. Use the same eligibility check in `placement.go` for proxy reservations and direct placement. Keep backend I/O in `proxy.go` outside the scheduler lock. Periodic leases have separate ownership rules in `periodic.go`.
* The CLI owns its serial placement cache in `control/cmd/was/placement.go`. Share retry policy across integer, text and binary calls. Keep the shared-memory frame and its lifetime rules in `control/internal/local` and `runtime/ipc`. Do not retain slices of a returned frame.
* Keep the shared build until the IPC C ABI, wire contracts, publishing and compatibility tests can support independently released repositories. Avoid exposing implementation details across these boundaries.
* Use Rust and Go for unit tests. Use Python’s standard library for process, container and benchmark orchestration. Keep timing loops inside the client. Make targets provide the public entry points.

## Runtime review checklist

Adapted from Gerard Holzmann’s [Power of Ten](https://spinroot.com/gerard/pdf/P10.pdf). WAS uses managed runtimes and dynamic deployment. These guidelines apply most strictly between admission and reply.

1. Bound payloads, fan-out, queue depth, retries, outstanding work and memory. Give long-lived service loops explicit shutdown paths. Test saturation and recovery.
2. Prefer simple control flow and small functions. Check invariants at trust boundaries. Test malformed inputs and error paths. A guest trap must leave other work runnable.
3. Preallocate and reuse buffers when ownership is clear. Avoid allocations, synchronous I/O and unnecessary locks on the invocation path. Measure remaining copies and allocations before introducing unsafe optimizations.
4. Keep unsafe and foreign code behind narrow interfaces. Document lifetime, aliasing and bounds assumptions. Check pointer arithmetic and sizes before touching guest memory.
5. Check fallible operations. Explain deliberate best-effort behavior and count lost work. A lost reply is an unknown execution outcome.
6. Prefer maintained libraries, especially for identity and cryptography. Justify custom protocols with reproducible measurements, failure tests and an owner.
7. Run formatting, Clippy, vet, race and correctness checks. Report warm and cold latency, queueing, memory, CPU and refusals under the same load for performance-sensitive changes.

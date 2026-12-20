# Testing WAS

Run from the repository root. Native targets use the [build toolchain](../docs/getting-started.md#build-tools) and the host’s shared memory. Container tests use Make, Docker with Linux containers and Python 3.9 or later. The tenant and broker tests also require Docker Compose.

Start with `make test lint`. Add `make brokers test-delivery docker-e2e test-tenants` for Docker. For a release, see [live infrastructure](../docs/live-checks.md), [two hosts](../docs/operators.md#rehearse-on-two-hosts) and [latency comparisons](#compare-release-builds).

## Local verification

Run [the verification script](../scripts/ci.sh) on macOS and Linux for the commit being reviewed. Install pkg-config and ZeroMQ development headers on both hosts. Linux also needs Docker Compose and the Rust targets `wasm32-unknown-unknown` and `wasm32-wasip2`.

```sh
bash scripts/ci.sh
```

Both hosts run unit, lint, race, recovery, rollout, routing and local performance checks with ZeroMQ enabled. Linux also checks WASI, guest memory, structured payloads, telemetry, network transports, tenant isolation and live brokers. A failed command stops the run.

On Linux, use `bash scripts/ci.sh ../was-base` to include a full latency comparison against a separate, trusted checkout of the base commit. The comparison builds and executes both trees. Keep their build directories separate. Review the results before merging and rerun checks after changes.

## Test targets

| Target | Coverage |
| --- | --- |
| `make unit` | Rust workspace and Go packages, including audit crash recovery, failed journal writes, SPIFFE authorization, worker identity and lease conflicts, job admission and result byte accounting, per-caller and tenant saturation and recovery, live ID and leaf revocation, invalid policy recovery, certificate rotation and trust removal using a local Workload API fixture |
| `make e2e` | State isolation and opt-in reuse, pipelines, live replacement, jobs, events, heterogeneous workers, inventory refresh, stale routes and periodic takeover |
| `make test-recovery` | Competing conditional deployments, interrupted startup, forced worker kills, deployment and job write failures, rollback, retention, live backup, restore, corruption and expiry |
| `make test-rollout` | [Standalone canary](../docs/rollouts.md) with two durable workers, stale plans, slot limits, failed probes, client and worker restart, repeated reconciliation, incompatible modules and retention of an old rollback point |
| `make test-routing` | [Mixed builds](../docs/placement.md#pin-a-build) through proxy, leases and direct IPC. Checks include stale advertisements, name-only workers, 64 KiB binary calls, contract mismatch, rollback, restore, drain and removal. |
| `make test-webhooks` | Kill and restart a [durable webhook connector](../docs/connectors.md#durable-webhooks) with a paused worker. Check queued delivery, ambiguous outcomes, capacity, deduplication, trace propagation, guarded redrive and discard. |
| `make test-upgrade PREVIOUS_TARGET=/path/to/old/target` | [Upgrade and restore](../docs/recovery.md#rehearse-a-binary-upgrade) a disposable worker across two builds, including stored jobs, seed data and a live revision. |
| `make test` | Unit, local end-to-end, standalone recovery, mixed-build routing, canary rollout and durable webhook suites |
| `make lint` | Rust formatting, Clippy, Go module verification, gofmt, vet and race detector |
| `make test-sensor` | [WIT component](../examples/sensor-summary/), generated project, interface checks, live replacement, JSON and MessagePack via worker and proxy. Requires `rustup target add wasm32-wasip2`. |
| `make memory` | Generate a schema, check typed replacements and invalid input, verify guest trace IDs and log filtering and sample worker RSS across 6,500 calls. Requires `rustup target add wasm32-unknown-unknown`. |
| `make test-otlp` | [OTLP](../docs/telemetry.md) log and span correlation, redaction, tenant separation, partial rejection, large replies, stalls, recovery and shutdown. Requires `wasm32-unknown-unknown` and loopback HTTP. |
| `make -s perf-otlp SAMPLES=10000` | Checked direct calls with export disabled and a healthy or blocked loopback collector. Reports worker CPU, peak RSS and span counters including the warm-up. |
| `make stress` | Background traffic, metric accounting, low file limits and recovery. Requires Python and a non-loopback IPv4 interface. |
| `make brokers` | Native client and worker with Redis, RabbitMQ and Redpanda on temporary loopback ports. Check stable IDs on dead letters, missing RabbitMQ queues, redelivery after RabbitMQ restart and committed offsets across Kafka restart. Requires Docker Compose and Python. |
| `make test-delivery` | [Broker latency, replay and Kafka group recovery](../docs/delivery.md) with a native worker and temporary Docker brokers. |
| `make test-tinygo` | Generate, build and deploy TinyGo integer and byte templates. Check direct and proxy calls through 64 KiB. Requires TinyGo and a compatible Go installation. |
| `make test-tenants` | Check private IPC, container limits, same-name deployments, job and trace isolation, [neighbor latency under CPU and memory pressure](../docker/README.md#isolated-workers) and continued service after a peer is killed. |
| `make docker-e2e` | Two containers with separate IPC namespaces, an internal bridge, HTTP events, durable webhook publisher and operator roles over mTLS, conditional deployment and deletion, SPIFFE function grants, SIGHUP revocation and re-registration, Rust worker registration, renewal, expiry, recovery, drain and replacement, durable deployment and deletion records, cross-function and cross-caller job denial, isolated result eviction, trace filtering, registration, mixed routing and failover |
| `make perf-state` | Compare fresh and stateful core instances with integer and byte payloads on direct and proxied routes. Add `RATE=3000` for fixed-rate arrivals. |
| `make perf-recovery` | Compare volatile and recovered workers on integer and WIT calls, then measure checked asynchronous jobs. Requires wasm32-wasip2. |
| `make perf-isolation` | Check direct and proxy latency at fixed foreground and background job rates with both storage modes. |
| `make perf-sensor` | Checked WIT records, tuples and both result variants in JSON and MessagePack, direct and proxied. Add `RATE=3000` for preconnected fixed-rate arrivals. Requires wasm32-wasip2. |
| `make perf-mixed` | Five synchronized streams during replacement, saturation and recovery, first direct and then proxied. Requires wasm32-wasip2. |
| `make perf-burst` | Run the three phases on one uninterrupted schedule per stream. Report the first recovery reply, outstanding work and return to steady latency. Requires wasm32-wasip2. |
| `make docker-perf-burst` | Exercise continuous recovery between a mutual TLS client container and a durable worker. |
| `make perf` | Two direct shared-memory runs, a proxied run and a leased run |
| `make perf-payload` | Compare checked binary calls, CPU and peak RSS for two sizes over direct and proxied shared memory. |
| `make docker-perf` | Direct HTTP and local proxy to remote HTTP |

The network and tenant tests remove their temporary image tags on teardown. Docker may retain reusable build layers. The network tests allocate their own Docker bridge. They publish no ports. Temporary certificates stay inside the test containers. `make docker-e2e` also fills a private 1 MiB tmpfs to check that IPC metadata exhaustion fails startup promptly with a useful diagnostic. The broker suite binds random ports on loopback. The ZeroMQ socket test runs in the Docker builder and in CI with `GOFLAGS=-tags=zmq`. Make clears inherited `WAS_*` configuration for reproducibility.

## Measure latency

```sh
make -s perf SAMPLES=10000 > local.jsonl
make -s perf-payload SAMPLES=10000 > target/payload.jsonl
make -s perf-payload RATE=1000 SAMPLES=2000 > target/payload-rate.jsonl
make -s docker-perf SAMPLES=10000 > network.jsonl
make -s perf-sensor SAMPLES=10000 > target/sensor.jsonl
jq -c '[.via // .host, .round_trip_ns.p99, .round_trip_ns["p99.9"]]' local.jsonl network.jsonl
```

The integer routes perform one warm-up followed by sequential calls to `inc`, checking that 42 produces 43. The sensor routes validate the expected structured result on every response. An error fails a serial run. The CLI reports nearest-rank percentiles and maxima in nanoseconds.

The payload test invokes `upper` on all 256 byte values repeated to 4 KiB and 48 KiB. It compares every successful raw reply byte for byte, including the warm-up, and reconciles each run with the worker invocation count. It uses a single worker, a proxy with one slot and eight preconnected client slots at fixed rate. Reverse the case order with `python3 tests/payload_cost.py --reverse --samples 10000`. Alternate builds and compare outcomes before comparing successful-call percentiles. Client CPU covers the measured loop and report calculation. Server CPU deltas also include warm-up and sampling. Peak RSS is a process lifetime high-water mark shared across cases on each server. Raw replies have no embedded worker timings.

* `round_trip_ns` starts before any placement renewal and ends after the client reads and validates the reply.
* `worker_elapsed_ns` starts at submission and ends when the guest returns. It includes queueing.
* `execution_ns` covers the worker’s guest invocation, including runtime bookkeeping.

Percentiles are computed independently. Subtracting p99 values does not give the p99 of network time. A serial client slows down when the server stalls. Use this test to compare warm paths, then test the intended arrival rate and payload mix on deployment hardware.

The short checks validate report structure. The full comparison alternates three 10,000-call runs per build for each suite. It prints per-route median and p99 changes and saves samples in `target/comparison/`. Timing warnings are advisory. A slowdown must exceed 10% and the observed relative range, and repeat in all three pairs. A range over 25% or an unconfirmed slowdown above 10% is inconclusive. These initial heuristics need calibration.

```sh
python3 tests/performance.py --samples 10000 --local local.jsonl --budget-ns 500000
python3 tests/performance.py --samples 10000 --network network.jsonl
python3 tests/performance.py --samples 10000 --sensor target/sensor.jsonl
```

A zero or omitted budget checks report structure only. To compare two working trees, run `python3 tests/performance.py --samples 10000 --reference /path/to/base`. Both versions need the same structured workload set. A base that only supports the old JSON benchmark leaves the comparison incomplete.

### Compare release builds

Keep the previous build’s `was`, `was-scheduler` and `release/was-node` together in a separate target directory. The [paired runner](paired.py) executes trusted binaries from both builds against the same current guest binaries and test scripts. Rebuild the current tree first. On Linux, select CPU lists allowed by the host for the client, proxy, first worker and second integer worker in that order.

```sh
make build sensor
python3 tests/paired.py /path/to/previous/target --sensor --idle-seconds 3 \
  --cpus 0,1 2,3 4,5 6,7 > target/pairs.jsonl
```

Omit `--cpus` and `--idle-seconds` outside Linux. Omit `sensor` and `--sensor` to skip WIT. Four pairs alternate build order and reverse the binary case order on odd pairs. Defaults are 10,000 serial calls per case and 2,000 binary arrivals at 1,000/s. Use `--rate 0` for serial only. With all options, expect 25 JSON lines per build per pair. Require a successful exit before comparing results. Group by build, suite, route, rate, size, encoding and case. Compare medians of run-level percentiles alongside total outcomes, keeping interrupted attempts separate.

The Linux idle probe samples CPU time and voluntary context switches from `/proc` on an additional worker and proxy. The switch count covers threads present in both samples. It cannot count hardware wakeups. The first call from a new client includes attachment. The direct probe wakes the worker before the proxy probe. CPU affinity does not reserve cores. Record CPU topology, competing loads, OS and toolchains with the report. See the [paired measurements](../docs/performance.md#binary-payloads-and-placement).

### Structured workloads

The sensor suite uses a nested range and four readings. The `wide` cases change the encoded request size with JSON whitespace or wider MessagePack integers and keep the result unchanged. The `err` cases reverse the limits and change the reply size while preserving the original request length. Sizes describe guest payloads. The JSON transport also carries an outer envelope. The binary route returns just the payload, so only client timings are available.

Use `-expect` before `bench` to validate integer or text outputs. For `-abi wit` the CLI compares decoded JSON, preserving 64-bit integers. For `-abi raw`, supply hexadecimal input and a required hexadecimal result. The suite compares every byte with independently specified MessagePack vectors. Fixed-rate mismatches count as failures. Validation is included in client time.

## Fixed-rate traffic and memory

Run `make -s perf-state SAMPLES=10000` and repeat with `RATE=3000`. Each policy runs on a separate worker. The worker CPU delta includes preparation of fresh stores, and peak RSS covers the worker lifetime. A reset error fails the check. Compare scheduled counts with successes, skips and refusals before comparing percentiles. Execution timing ends at guest completion. Reset work after a reply can affect queueing for subsequent calls.

With worker A running, try `target/was -rate 1000 -in-flight 8 -n 10000 bench inc 41`. Add `-abi bytes` for text or JSON payloads. The generator schedules independently of replies and skips arrivals when all slots are occupied. The single warm-up call is timed separately in `warmup_ns`. No extra guest calls are made to fill the pool.

For local fixed-rate tests, `-preconnect` attaches one handle per in-flight slot before warm-up and reports this separately in `preconnect`. To compare with the ordinary on-demand attachments, run `make -s perf-state RATE=3000` then `python3 tests/state_cost.py --rate 3000 --preconnect` in a clean environment. A timed-out IPC call is an unknown execution outcome and is never automatically replayed.

| Measurement | Population and boundaries |
| --- | --- |
| `scheduler_lag_ns` | All scheduled arrivals, including skips. Delay before the generator checks for a free slot. |
| `outcomes.timeout` | Includes transport timeouts, HTTP 504 and terminal `queue_timeout` jobs. Reconcile with `was_queue_timeouts_total` before attributing the cause. |
| `start_delay_ns` | Attempted calls, from due time to client start. A delay over one interval counts as a late start. |
| `late_start_outcomes` | Late starts split by outcome. Their sum equals `late_starts`. A skipped arrival has no start. |
| `late_start_deadline_misses` | Subset of reported worker deadline misses whose client calls also started late. Overlap alone cannot attribute a worker delay to a client. |
| `scheduled_to_reply_ns` / `round_trip_ns` | Successful calls. The first includes start delay. The second starts at the client call. |
| `worker_wait_ns` / `execution_ns` | Successful calls. Worker release to execution start, then execution to guest completion. Their sum per call is `worker_elapsed_ns`. |
| `outside_worker_ns` | For each successful timed JSON invocation, subtract worker elapsed time from the corresponding round trip, floored at zero. Includes client work, transport, routing and handler scheduling. |
| `slowest_calls` | Up to eight successful calls by descending round trip. Each carries its zero-based arrival index, start delay and the worker wait and execution for that same invocation. Raw responses omit worker timings and include this list only with IPC timing enabled. |
| `warmup_connect` / `load_connect` | Local IPC attachment attempts, failures, cumulative and longest duration in each phase. Concurrent attempts can overlap. |
| `client_cpu_seconds` / `client_peak_rss_bytes` | CPU from just before load through percentile calculation, and lifetime peak RSS of the CLI process. |

`perf-state` splits refusals by worker and proxy using the worker counter delta. Compare outcomes before percentiles. A skipped arrival never reached the service.

### IPC timing

Use `-ipc-timing` on a local serial or fixed-rate `bench` with a direct or proxy endpoint. Leased placement and remote addresses are excluded. The client times its own shared-memory exchange. For a proxy address this covers the client-to-proxy exchange, including the time the proxy spends waiting on its backend. The wire format stays the same. Leave this option off for comparisons of ordinary production traffic. The extra clock reads and per-response diagnostics have a cost.

```sh
python3 tests/payload_cost.py --samples 50000 --ipc-timing > target/binary-stalls.jsonl
python3 tests/payload_cost.py --samples 2000 --rate 1000 --ipc-timing > target/binary-load.jsonl
```

Serial reports set `start_delay_ns` to zero and preserve the original call index before sorting for percentiles. Use `--ipc-timing` with `tests/isolation_cost.py` or `tests/mixed.py` to check delays with competing work.

| Field under `ipc` | Successful calls included |
| --- | --- |
| `send_ns` | Native buffer loan, request publication and notification |
| `wait_ns` | Time after notification through receipt and validation of the reply channel |
| `parked_ns` | Portion of wait time inside event waits, including any time descheduled there. Zero for calls that finish while polling. |
| `client_ns` | Per-call round trip less send and wait time. Includes setup, copies, Go scheduling, result validation and any earlier stale-handle attempt. |
| `calls`, `parked_calls`, `empty_wake_calls` | Number of successes, those that used at least one event wait, and those that saw at least one wait return zero events |

JSON `slowest_calls` entries also include these native durations and counts of waits and empty wakes for each individual call. A zero-event wake can follow a timeout or coalescing. A long wait can include server execution. Never add worker timings to client waits or infer a lost event solely from a wake count.

To exercise new connections, run `target/was -rate 1000000 -in-flight 8 -n 8 bench inc 41` against the same worker in fresh CLI processes. This schedules a single burst of eight calls. Compare `load_connect.max_ns` across repeated runs and check the attempt counts. The warm handle can serve more than one call. This burst does not measure sustained throughput.

On Linux and macOS, `make memory` reports a warm 250-call run at 250 requests/s. Worker CPU seconds are the difference between two process samples and include background work and metrics collection. Peak RSS in bytes is the kernel high-water mark since worker startup, including compilation. Prometheus exposes both as `was_process_cpu_seconds_total` and `was_process_peak_rss_bytes`.

The retention test samples worker RSS after warm-up and three more batches. Override the initial 16 MiB growth budget with `RSS_GROWTH_KIB`. This is a coarse retention check. Guest linear memory requires a separate measurement.

## Storage and job latency

```sh
make -s perf-recovery SAMPLES=10000 > target/recovery-forward.jsonl
python3 tests/recovery_cost.py --reverse --samples 10000 > target/recovery-reverse.jsonl
make -s perf-recovery SAMPLES=10000 RATE=3000 > target/recovery-rate.jsonl
python3 tests/recovery_cost.py --samples 10000 --rate 3000 --churn > target/recovery-churn.jsonl
```

Each mode starts a fresh worker. The SQLite case imports the initial registry and restarts from disk with no seed files configured. The first six rows per mode check direct and proxy calls using an integer, WIT JSON and MessagePack. A positive `RATE` uses preconnected local handles. Compare skipped starts and refused calls alongside successful latency.

The seventh row measures serial job submissions on a direct worker. Run `target/was -node shm://a -n 10000 -expect 43 bench-jobs inc 42` against a disposable worker to repeat that part. These calls consume real quota and can evict older results. The Go client validates every admission, polls the same UUID and checks the worker, function, revision and integer result. It never resubmits an uncertain call. `admission_ns` ends at the checked 202 response. `time_to_result_ns` includes admission and polling through the checked terminal result. `polls` counts all timed reads. Each read waits up to 10 ms for publication by default. Use `-wait-ms 0` for immediate reads. Polling backs off by 1 ms after four consecutive queued reads. There is one untimed warm-up. For durability and restart semantics see the [operator guide](../docs/recovery.md).

With `--churn`, a second integer function on the same worker runs serial job batches of 2,000 with a fresh client per batch. The six synchronous measurements start after the first 1,024 jobs fill the history. The standalone job row is omitted. Each route records the background invocation count and approximate rate over the benchmark process lifetime, including startup, warm-up and metrics sampling. Compare each mode to its own idle baseline. The single background client runs as quickly as results arrive, so its offered load varies with storage latency.

## Fixed foreground and job rates

```sh
make -s perf-isolation SAMPLES=10000 RATE=3000 JOB_RATE=1000 > target/isolation.jsonl
make sensor
python3 tests/isolation_cost.py --storage sqlite --mode same separate --abis i32 wit raw
target/was -node shm://a -rate 1000 -in-flight 4 -preconnect -n 3334 -expect 43 bench-jobs inc 42
python3 tests/containers.py isolation --samples 10000 --storage sqlite --mode separate --placement shared split
```

The default matrix produces twelve JSON lines. Each storage mode runs the following cases with direct and proxied foreground traffic. The proxy has one worker slot. Job traffic always uses direct IPC.

* `quiet` runs only the foreground generator.
* `same` runs a second function for jobs on the same worker.
* `separate` moves the job function to another process with its own IPC endpoint and database on the same host. CPU and disk remain shared.

Each active job history fills before measurement. One client per stream stays connected for the entire measured interval. Both clients convert a common Unix millisecond `-start-at` to monotonic time before warm-up. Foreground calls have eight slots and jobs have four, held through result verification. The job count rounds up to cover the same duration. Compare `foreground.outcomes` and `jobs.outcomes` before comparing percentiles. A matched offered rate can still lead to different completion rates.

The `jobs.slowest_calls` entries retain admission time and poll count. To align a slow call across streams, add `index / offered_per_second` seconds and `start_delay_ns` to the shared start. Time overlap alone cannot establish cause. Process CPU and context switch deltas include setup, warm-up and scrapes. On durable workers, `jobs.writer` records [writer histogram](../docs/recovery.md#asynchronous-jobs) deltas for admission and completion including one warm-up. Each stage reports a sum in nanoseconds, a count and cumulative counts up to 1 and 5 ms. Subtract a cumulative count from the stage count to find operations above the threshold.

The default `--placement system` leaves scheduling to the OS. On Linux, `--placement shared split` tests both CPU layouts. The runner groups the allowed logical CPU IDs in sorted order into five equal sets, leaving any remainder unused. It assigns them to the foreground worker, second worker, proxy and two generators. With `shared`, both workers use the first set. With `split`, only the second worker moves, so the comparison applies to `--mode separate`. Each child inherits the mask at launch. Check `cpu_sets` in the output and record the topology and cgroup limits. At least five logical CPUs must be allowed. CPU affinity cannot reserve physical cores on a shared host.

The Docker command runs the same harness in a temporary Linux container with networking disabled. It accepts the same options. The worker databases live on the writable container filesystem. Repeat both orders with `--placement split shared --routes proxy direct` to check for ordering effects.

## Mixed load and recovery

```sh
make -s perf-mixed SAMPLES=10000 RATE=1000 > target/mixed.jsonl
python3 tests/mixed.py --samples 10000 --rate 1000 --sample-ms 50 > target/burst.jsonl
```

Each phase runs separate integer, byte, WIT JSON, WIT MessagePack and CPU-bound clients. All five clients preconnect four handles each, warm up once and share a `-start-at` time in Unix milliseconds. The Go clients convert it to monotonic time and fail if setup misses the start. The proxy has eight backend slots. The CPU-bound function has one waiting slot, the other measured functions have 32 each.

`RATE` is per stream, defaulting to 1,000. During steady traffic the harness times a live replacement of a separate function and verifies the new output. It then offers 30,000 arrivals/s per stream, followed by another run at the original rate on the same worker. Clients restart between phases. Recovery demonstrates renewed service after setup and warm-up. It does not measure the earliest recovery instant.

Each line includes one phase and route. The harness reconciles each stream's successes, warm-up and refusals with the worker counters, checks for an empty queue after draining, and fails on traps, resets that fail, timeouts or unexpected outputs. Skips and admission refusals remain visible. Worker and proxy CPU deltas include client setup, the wait for the common start, scrapes and any deployment work. Peak RSS covers each process's lifetime. The shared-memory scheduler exposes process counters at `GET /metrics`.

Optional sampling adds a burst timeline of queue depths, capacities, calls, refusals and process-wide context switches. The timestamps bound each scrape. Scraping opens an extra IPC handle and perturbs the run. Compare against an unsampled run and use OS tracing for thread-level scheduling attribution.

### Continuous recovery

```sh
make -s perf-burst SAMPLES=10000 RATE=1000 > target/continuous.jsonl
python3 tests/mixed.py --continuous --samples 3000 --rate 1000 --sample-ms 50 --ipc-timing
make -s docker-perf-burst SAMPLES=10000 RATE=1000 > target/continuous-tls.jsonl
make -s docker-perf-burst SAMPLES=3000 RATE=100 BUDGET_US=1000 > target/continuous-budget.jsonl
target/was -node shm://a -preconnect -in-flight 4 -rate 1000 -burst-rate 30000 -n 10000 -expect 42 bench inc 41
```

The local run emits one JSON line per route. The Docker run emits one line for a direct worker with SQLite enabled and mutual TLS on an isolated bridge. One TLS warm-up establishes a connection per client. Additional connections may open during load. Local runs attach all four shared-memory handles per stream before warm-up. These two environments have different transport, storage and CPU costs.

Each stream schedules `SAMPLES` arrivals per phase. It keeps the same client, in-flight slots and monotonic clock for all three phases. It changes rate without draining, warming up again or computing percentiles between phases. The deployment starts halfway through the scheduled steady phase. Optional scrapes run from the scheduled burst through recovery. CPU, memory, connection and rejection-source accounting cover the entire run. The harness checks all successful outputs and reconciles each stream’s totals with one warm-up and the worker’s counters.

Within each workload, `phases` lists steady, burst and recovery in order. A call belongs to the phase when it was due. `offset_ns` and `duration_ns` describe the offered schedule. Throughput divides successes by at least that duration, extending it to the last observed completion or skip if necessary. Phases can overlap in real time.

The `recovery` object uses the scheduled end of the burst as time zero.

* `in_flight_at_boundary` counts previous calls already started and still outstanding. `prior_starts_after_boundary` counts previous arrivals whose calls started late across the boundary. `prior_drained_ns` is the last completion time across both groups, or zero when neither exists.
* `first_success_ns` is the first verified completion of a recovery arrival, even when replies are reordered. The corresponding `first_success_index` is zero-based within recovery.
* `reference_ns` is this stream’s steady p99 from scheduled arrival to verified reply. Starting with the first full window after prior work drains, the test looks for three consecutive, non-overlapping 100-arrival windows with at least 99 successful replies per window within that reference. Skips, refusals and slow replies all count against the allowance. `stable_ns` reports when all observations through the third window were available. `stable_from_index` identifies the first window’s first arrival.
* A missing first reply or unconfirmed stability is reported as `null`. Fewer than 300 recovery arrivals cannot confirm stability. The reference is relative to that run. An already slow steady phase can make this criterion easy to meet. Inspect absolute latency and all outcomes before interpreting it.

### Fixed latency budgets

Use `-budget-us` with `-rate` and `-expect` on a direct or proxy `bench`. The duration is a positive integer in microseconds. The mixed tests accept `--budget-us` or `BUDGET_US` through Make. The same limit applies to every stream and phase. There is no default. The illustrative 1 ms value in the smoke tests checks accounting only. Scoring happens after the run and never changes the request timeout, admission or retry policy.

Each phase reports `budget.limit_ns` and counts all scheduled arrivals. `on_time` requires a verified reply by that limit, measured from the scheduled arrival, and no reported worker deadline miss. Raw MessagePack replies expose only client timings. `missed` includes all skips, refusals, timeouts, failures, successful `late_replies` and `worker_only_misses` (otherwise timely replies that missed their worker deadline). Each arrival counts once.

With a burst, `recovery.budget_stable_ns` applies the same three-window rule to this fixed limit independently of `stable_ns`. `budget_stable_from_index` identifies the first qualifying window. If stability remains unconfirmed, the time is `null`. A brief qualifying interval can coexist with poor performance elsewhere in the phase. Compare the full `on_time` count with `scheduled` as well.

## Two hosts

For a disposable remote worker with the example functions run `python3 tests/remote.py --remote IP:PORT` or use an HTTPS endpoint with [credentials](../docs/getting-started.md#remote-access). The test intentionally traps a function. Add `--bench-n 10000` to measure a stable route after checking health, traces and metrics.

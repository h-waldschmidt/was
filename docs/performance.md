# Runtime review and local measurements

20 December 2026

**Release assessment.** WAS is useful for trusted functions on an isolated host. [Standalone storage](recovery.md) can retain live deployments and job records across process restarts. An expired periodic lease stops future ticks but cannot revoke a side effect already in progress. The measurements below show long delays on some calls. They do not establish deterministic deadlines, safe execution of hostile guests or recovery after host loss.

## Binary payloads and placement

The original scheduler chose workers by capacity alone. With a healthy empty worker registered first and `inc` on a second worker, a direct call returned 6 for input 5. Both the proxy and leased route returned 404. [Placement](placement.md) now checks the same inventory and registration lifetime on both routes. A lease does not reserve a slot. The scheduler separates membership, placement, forwarding and periodic ownership. It keeps backend I/O outside the placement lock. The network listener limits connections before TLS and bounds simultaneous invocation handlers.

The Go shared-memory client now assembles a request in the same exclusively borrowed frame that will receive the reply. The native exchange consumes the request before writing the reply. A failed send that proves non-delivery preserves the request. Forwarding can consume privately owned body bytes directly. Keep the shared build while the Go and Rust sides of this contract evolve together. The 60 µs spin and 5 ms recheck remain unchanged.

### Warm calls

Four [alternating pairs](../tests/README.md#compare-release-builds) compared the previous working build with the update before adding optional serial diagnostics. Each build used its own release client, scheduler and Wasmtime worker with the same guests on each host. Each case checked one warm-up and 10,000 serial replies. Integer routes used the two example workers with their periodic ticks. The lease row includes renewal when due and excludes initial placement. Raw calls used one worker with a one-slot proxy. Binary case order reversed every pair. All routes used local shared memory, fresh guest state and no IPC timing probes or TLS.

* **Mac** ran unpinned on a shared 10-core M1 Pro with 16 GiB, macOS 27.2.1, Rust 1.95.0 and Go 1.27.4.
* **Linux** ran in Ubuntu 24.04 on WSL2 6.6.87.2, Ryzen 7 9800X3D, eight virtual CPUs, 23 GiB, Rust 1.100.1 and Go 1.26.0. CPU lists were 0–1 for the client, 2–3 for the proxy, 4–5 for the first worker and 6–7 for the second integer worker. The VM shared its host. Compare builds within each environment.

Each cell gives the median of run-level p50 / p99 / p99.9 in µs. All serial comparisons below had 40,000 verified replies per build per row and host.

| Route | Mac previous | Mac updated | Linux previous | Linux updated |
| --- | ---: | ---: | ---: | ---: |
| Integer direct A | 21.7 / 85.5 / 200.6 | 21.6 / 148.6 / 297.8 | 141.9 / 234.3 / 352.5 | 140.8 / 240.1 / 345.1 |
| Integer direct B | 21.4 / 83.7 / 209.2 | 21.9 / 92.3 / 227.8 | 148.9 / 237.6 / 350.0 | 148.4 / 250.3 / 344.8 |
| Integer proxy | 109.4 / 251.3 / 448.0 | 106.1 / 244.0 / 508.2 | 390.1 / 510.0 / 635.8 | 364.0 / 504.1 / 623.7 |
| Integer lease | 22.4 / 83.2 / 225.6 | 22.1 / 80.0 / 201.7 | 157.5 / 260.0 / 348.1 | 153.3 / 247.3 / 320.3 |
| Direct 4 KiB | 29.8 / 167.2 / 239.5 | 27.9 / 171.1 / 346.6 | 191.8 / 315.1 / 463.7 | 184.6 / 273.7 / 365.7 |
| Direct 48 KiB | 160.9 / 381.4 / 865.4 | 141.4 / 282.6 / 381.1 | 259.4 / 523.4 / 610.4 | 229.4 / 356.6 / 432.8 |
| Proxy 4 KiB | 128.9 / 360.4 / 1384.9 | 119.7 / 309.8 / 793.2 | 414.3 / 561.7 / 709.4 | 394.1 / 521.9 / 656.0 |
| Proxy 48 KiB | 315.8 / 629.8 / 980.5 | 222.6 / 524.7 / 1586.1 | 540.7 / 872.5 / 1043.4 | 435.4 / 653.8 / 810.9 |

The 48 KiB median and p99 fell in every pair on both routes on both hosts. On the Mac the proxy p99.9 rose in every pair. Integer direct A p99 also rose in three of four pairs on each host. Investigate these tails separately before setting a deadline. An earlier Mac attempt stopped after a previous-build 48 KiB proxy timeout and slow shutdown. Its partial results are excluded. In a separate check the updated proxy completed 100,000 calls at 48 KiB and 100,000 integer calls without restart, output errors or missing worker counts. Maxima were 24.45 and 8.17 ms.

**Longer Mac check.** Four additional alternating pairs each issued 50,000 serial 48 KiB proxy calls. Median p50 / p99 / p99.9 changed from 311 / 736 / 2323 to 218 / 547 / 2394 µs. Each build had lower p99.9 in two pairs. The worst successful call took 3.995 s on the previous build and 72.7 ms on the update. The cause of the earlier timeout and this stall remains unresolved. Follow up with [per-call IPC diagnostics](../tests/README.md#ipc-timing) and OS traces. The successful-call maximum must be considered separately from p99.9.

**Diagnostic runs.** With timing enabled on the updated client, each Mac case ran 50,000 calls. The slowest 48 KiB direct call spent 18.95 of 19.10 ms in four event waits, three returning zero events. The slowest proxy call at that size spent 9.99 of 10.12 ms in two waits. In a separate unpinned Linux run of 10,000 calls per case the slowest 4 KiB proxy call spent 3.79 of 4.35 ms sending. These measurements include time descheduled in each stage. The proxy wait includes any time on the backend. Neither measurement identifies the cause of the four-second outlier.

### Cost of pinning a build

Eight alternating pairs on the shared Mac compared name-only calls with [module and contract pins](placement.md#pin-a-build) using the same routing build, before adding optional telemetry export. Each case used one dynamically registered example B worker, including its periodic tick, a one-second heartbeat, a 15-second registration lifetime and local shared memory. The client ran `-expect 42 -n 5000 bench inc 41` in each mode and checked all 240,000 measured replies. Each run excluded its warm-up. These short lease runs exclude initial placement and finish before renewal.

Each cell gives the median of run-level p50 / p99 / p99.9 in µs.

| Route | Name only | Module and contract |
| --- | ---: | ---: |
| Direct | 22.0 / 73.5 / 203.7 | 22.6 / 78.4 / 215.0 |
| Leased | 21.1 / 77.6 / 210.2 | 22.4 / 81.6 / 192.4 |
| Proxy | 105.9 / 206.5 / 356.8 | 113.4 / 261.2 / 689.2 |

The proxy paid the largest cost. Its pinned p99.9 ranged from 326 to 3,299 µs. Prefer a direct connection or a leased route when the caller can reach the worker and policy allows it. Keep the proxy where it enforces tenant access. These measurements do not establish a deadline.

The proxy now passes the validated path to its backend request without reparsing the digests. With an in-memory backend, `BenchmarkProxyBuild/contract` saved one allocation and 288 bytes per request. In six separate pairs with static inventory, median pinned p50 fell from 112.5 to 110.6 µs. Median p99 was nearly unchanged at 210.2 and 210.6 µs. The change leaves the longer delays unexplained.

### Telemetry export

Six runs per mode on the shared Mac used `make -s perf-otlp SAMPLES=10000` and reversed the mode order on alternating runs. Each worker hosted only a fresh integer increment function. The direct shared-memory client checked 10,000 serial calls per run. Worker CPU includes the warm-up and the wait for export counters to settle. The local HTTP fixture either acknowledged the JSON batches or withheld its reply. It performed no downstream storage. The table gives medians across runs. Span counts sum all six runs and include the six warm-ups.

| [Export](telemetry.md) | p50 / p99 / p99.9 (µs) | Worker CPU (s) | Peak RSS (MiB) | Sent / queue drops / collector drops |
| --- | ---: | ---: | ---: | ---: |
| Disabled | 23.8 / 135.7 / 407.4 | 0.405 | 15.2 | No exporter |
| Healthy | 23.8 / 141.0 / 324.2 | 0.485 | 18.0 | 60,006 / 0 / 0 |
| Blocked | 23.8 / 120.1 / 267.0 | 0.400 | 16.9 | 0 / 36,134 / 23,872 |

All calls returned the expected result, including during collector stalls. The healthy path used about 20% more worker CPU than disabled export. A 2 ms accumulation window cut median healthy CPU from 0.584 to 0.485 seconds compared with waiting separately for each event. The healthy p99 in that comparison went from 134.2 to 141.0 µs. Tail variation on this host prevents drawing a latency guarantee. A blocked receiver loses telemetry by design. Repeat with deployed collectors and guest log traffic before sizing production queues.

### Resource use and idle cost

For 10,000 serial 48 KiB proxy calls, median CPU seconds and peak RSS in MiB were as follows. The server deltas include the warm-up and sampling. Server RSS is the process high-water mark across cases.

| Host | Client / proxy / worker CPU, previous → updated | Client / proxy / worker RSS, previous → updated | First call incl. attachment, previous → updated |
| --- | ---: | ---: | ---: |
| Mac | 2.93 / 5.01 / 1.77 → 1.50 / 2.56 / 1.74 | 27.5 / 31.3 / 16.2 → 26.6 / 30.1 / 16.1 | 11.22 → 11.04 ms |
| Linux | 2.71 / 5.08 / 2.34 → 1.81 / 3.64 / 2.27 | 23.8 / 27.1 / 20.1 → 23.2 / 26.7 / 20.5 | 30.40 → 29.68 ms |

Across four three-second idle intervals per build on Linux, a separate worker without periodic ticks used 0–0.02 CPU seconds and the proxy used 0–0.01. The worker recorded 919–921 voluntary switches before and 911–925 after. The proxy recorded 250 before and 250–251 after. These are scheduling counters with coarse CPU accounting. Hardware wakeups remain unmeasured. A fresh client's first direct call after idle took 21.1–35.7 ms before and 23.7–29.6 ms after. The subsequent proxy call took 19.6–20.2 ms before and 19.9–29.6 ms after, with the worker already awake.

Linux also ran all twelve WIT cases, including both result variants and wider encodings. Direct p99 ranged from 298–388 µs before and 281–359 µs after. Proxy p99 ranged from 542–609 and 536–599 µs. Individual cases regressed. For example, proxied JSON success p99.9 rose from 691 to 898 µs while MessagePack success fell from 686 to 668 µs. The same prebuilt sensor guest ran on both Linux builds.

### Fixed-rate binary calls

Four runs per build each scheduled 2,000 calls at 1,000/s with eight preconnected slots. The proxy allowed one outstanding request. Outcomes total 8,000 per cell. All issued calls either succeeded or were explicitly refused. Timings are medians of run-level percentiles on successes in µs. The final column includes delay before the client started the call. A 2,000-call run has few observations beyond p99.9.

| Host and route | Success / refused / skipped, previous → updated | Round trip p99 / p99.9, previous → updated | Scheduled to reply p99, previous → updated |
| --- | ---: | ---: | ---: |
| Mac direct 4 KiB | 7994 / 0 / 6 → 7995 / 0 / 5 | 1285 / 5758 → 500 / 5100 | 1811 → 658 |
| Mac direct 48 KiB | 7988 / 0 / 12 → 7988 / 0 / 12 | 1728 / 5407 → 1454 / 7579 | 2195 → 1848 |
| Mac proxy 4 KiB | 7937 / 63 / 0 → 7860 / 120 / 20 | 1071 / 5693 → 720 / 8772 | 1250 → 1073 |
| Mac proxy 48 KiB | 7825 / 84 / 91 → 7832 / 147 / 21 | 826 / 18815 → 1317 / 8763 | 948 → 1632 |
| Linux direct 4 KiB | 7975 / 0 / 25 → 7976 / 0 / 24 | 372 / 7070 → 331 / 9400 | 1391 → 1365 |
| Linux direct 48 KiB | 7985 / 0 / 15 → 7988 / 0 / 12 | 679 / 1409 → 429 / 6072 | 1617 → 1467 |
| Linux proxy 4 KiB | 7147 / 853 / 0 → 7123 / 877 / 0 | 637 / 889 → 588 / 848 | 1600 → 1557 |
| Linux proxy 48 KiB | 7145 / 855 / 0 → 7250 / 750 / 0 | 1020 / 1289 → 755 / 1268 | 1892 → 1759 |

Linux proxy p99 improved in every pair at both sizes, with substantial refusals. The four updated direct 48 KiB p99.9 values ranged from 536 µs to 15.25 ms. Mac 48 KiB proxy p99 worsened in three pairs at this rate. Treat saturation and the cost of successful requests as separate release criteria.

The longer Mac check also repeated 4 KiB proxy traffic at 1,000/s with 10,000 arrivals per pair and build. Success / refused / skipped totals changed from 39,094 / 725 / 181 to 38,234 / 1,435 / 331. Median p99 rose from 1,119 to 1,572 µs while p99.9 fell from 7,776 to 6,474 µs. The updated build had fewer refusals in the first two pairs and more in the last two. Track this at matched completion rates on a controlled host before attributing the difference to a particular change.

### Foreground calls during job writes

One additional [isolation run](../tests/README.md#fixed-foreground-and-job-rates) per placement used the updated Linux build, separate workers, SQLite and IPC timing enabled. It scheduled 10,000 foreground calls at 3,000/s and 3,334 jobs at 1,000/s. The foreground worker used CPU 0. The job worker used CPU 0 or its sibling CPU 1 on the same virtual core. Proxy, foreground client and job client used CPUs 2, 3 and 4 respectively.

| Route and job CPU | Foreground success / refused / skipped | Round trip p99 / p99.9, µs | Scheduled to reply p99, µs | Jobs completed / skipped |
| --- | ---: | ---: | ---: | ---: |
| Direct, 0 | 9925 / 0 / 75 | 346 / 498 | 1960 | 569 / 2765 |
| Direct, 1 | 9946 / 0 / 54 | 303 / 669 | 1718 | 591 / 2743 |
| Proxy, 0 | 8899 / 1098 / 3 | 1139 / 1607 | 1783 | 557 / 2777 |
| Proxy, 1 | 8900 / 1015 / 85 | 1230 / 1871 | 1846 | 526 / 2808 |

No client reported a timeout or failed check. The job client skipped over 80% of offered work. This experiment cannot establish foreground cost at 1,000 completed durable jobs/s or the benefit of separate physical cores.

## Neighbor under resource pressure

Two Docker Desktop runs used [private IPC namespaces](../docker/README.md#isolated-workers) with one CPU, 512 MiB and 128 tasks per tenant. Tenant A ran four guest threads. Each [pressure call](../tests/fixtures/pressure.cpp) grew a fresh instance to 16 MiB, checked that the next page was denied, touched the new memory and ran a million increments. Tenant A scheduled 5,000 calls at 1,000/s with 12 client slots and a 10 ms deadline. Tenant B scheduled 1,500 checked integer calls at 500/s per phase with four slots and a diagnostic 1 ms budget.

Run `make test-tenants`, then `python3 tests/tenants.py --max-queue-us 5000`. Only A has the optional queue limit. On-time counts use all arrivals. Timings use successful calls.

| A queue limit | Stream | Success / refused / skipped / expired | On time | Scheduled to reply p99, ms | Worker wait p99 / max, ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Off | A pressure | 3748 / 82 / 1170 / 0 | 3181 | 53.47 | 3.51 / 46.37 |
| Off | B quiet | 1487 / 0 / 13 / 0 | 729 | 10.06 | 0.60 / 5.93 |
| Off | B overlap | 1498 / 0 / 2 / 0 | 1060 | 2.12 | 0.34 / 5.11 |
| Off | B recovery | 1465 / 0 / 35 / 0 | 666 | 18.19 | 0.74 / 20.16 |
| 5 ms | A pressure | 3902 / 98 / 964 / 36 | 3322 | 50.03 | 1.81 / 4.82 |
| 5 ms | B quiet | 1495 / 0 / 5 / 0 | 819 | 4.64 | 0.31 / 1.61 |
| 5 ms | B overlap | 1469 / 0 / 31 / 0 | 959 | 12.17 | 3.38 / 6.39 |
| 5 ms | B recovery | 1500 / 0 / 0 / 0 | 721 | 3.95 | 0.32 / 1.77 |

All 36 client timeouts matched worker queue expirations. A still missed its execution deadline on 66 successful replies with the cap and 118 without. Its worker used 4.50 and 4.46 CPU seconds respectively, with peak RSS below 88 MiB in both trials. All probes reconciled against the worker counters with no wrong outputs, traps, reset failures or remaining queue depth. B served the expected result during overload and after A was killed. Its latency varied substantially even in quiet periods. Repeat with dedicated CPUs and test cgroup memory exhaustion separately. These trials reached the guest memory limit only.

## Shared-memory buffers and latency

The Go transport used a garbage-collected pool for every 513 KiB reply buffer. A goroutine returning from the native call can resume on another Go processor, and collections can evict idle buffers. A process now keeps up to eight idle frames across endpoints, about 4 MiB when full. Overflow still uses a garbage-collected pool. Each Go listener reuses a single receive buffer and copies each request into separate storage before dispatch.

On the shared, unpinned M1 Pro, four pairs of release builds alternated build order and reversed route order for the last two pairs. Each run offered 10,000 checked integer calls. The serial runs used an idle worker. Concurrent runs used the [matched job rates](#matched-job-rates) with SQLite. The table gives medians of run-level round-trip percentiles in microseconds, with IPC timing disabled.

| Route and traffic | Previous p50 / p99 / p99.9 | Updated p50 / p99 / p99.9 | Previous → updated successes out of 40,000 |
| --- | ---: | ---: | ---: |
| Direct serial | 23 / 98 / 252 | 22 / 81 / 205 | 40,000 → 40,000 |
| Proxy serial | 110 / 277 / 841 | 109 / 250 / 563 | 40,000 → 40,000 |
| Direct during job writes | 44 / 2,140 / 5,969 | 42 / 1,421 / 4,916 | 39,543 → 39,727 |
| Proxy during job writes | 94 / 380 / 4,676 | 94 / 318 / 4,553 | 38,502 → 38,823 |

During writes, direct skips fell from 457 to 273 with no refusals. Proxy skips fell from 440 to 359 and refusals from 1,058 to 818. Neither path had timeouts or failed checks. Completed jobs rose from 13,146 to 13,206 with direct calls and from 13,135 to 13,145 with proxy calls. Median foreground peak RSS fell from 49.5 to 43.5 MiB direct and from 47.4 to 43.0 MiB via the proxy. The corresponding client CPU seconds went from 0.896 to 0.854 and 1.155 to 1.147.

One direct pair during writes regressed from 526 to 1,114 µs at p99. The remaining pairs improved. A separate three-pair check varying only the buffer policy counted 124 versus 74 foreground garbage collections across both routes. The main comparison also includes generator setup and polling changes. The runs cannot isolate the cause of each delay or establish a latency budget.

### Where slow calls spent time

Three diagnostic runs with [IPC timing](../tests/README.md#ipc-timing) before the buffer change observed 29,055 direct successes during job writes. Of these, 1,837 entered an event wait and 43 saw a wait return zero events. Among the eight slowest successes per run, 11 of 24 spent most of the round trip in event waits and 13 spent most outside the native exchange. Without jobs, 19 of 24 spent most of their time in waits. A wait includes any time descheduled there. These samples do not establish lost notifications. The 60 µs spin budget and 5 ms recheck remain unchanged.

## Recovery on a continuous schedule

The [continuous test](../tests/README.md#continuous-recovery) kept the same four slots per client across steady traffic, overload and recovery. Each of five streams offered 10,000 calls per phase at 1,000, 30,000 and 1,000 calls/s respectively. The worker replaced another function during steady traffic. These are single runs. Local direct and proxy used shared memory on macOS. The mutual TLS run used two Linux containers and a worker with SQLite. Differences between environments include storage, CPU scheduling and connection setup.

| Route | Steady successes | Burst successes / skips / refusals | Recovery successes / skips / refusals | First recovery reply across streams | Streams meeting stability criterion |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct | 48,853 | 10,132 / 38,306 / 1,562 | 49,549 / 375 / 76 | 0.08–1.56 ms | 5 of 5 |
| Proxy | 47,872 | 2,857 / 39,646 / 7,497 | 48,310 / 1,145 / 545 | 1.20–1.53 ms | 5 of 5 |
| Mutual TLS | 48,585 | 14,029 / 35,035 / 936 | 48,881 / 455 / 664 | 0.26–1.72 ms | 4 of 5 |

No phase had a timeout or failed output check. Most burst arrivals were skipped by the bounded clients. Those calls never reached the worker. After prior work drained, each stream needed three consecutive 100-arrival windows with 99 or more verified replies per window within its steady scheduled-to-reply p99. Confirmation took about 400 ms direct, 500 ms via proxy and 400 ms for four TLS streams. The slow TLS guest had 664 refusals and 76 skips during recovery and never met this criterion in ten seconds. Even the steady phase had 600 refusals for that guest. A relative threshold can hide an already slow baseline.

### Slow guest under mutual TLS

The follow-up ran `make -s docker-perf-burst SAMPLES=3000 RATE=250` with each of the rates below, all five streams and the same 30,000/s burst per stream. The table shows only the slow guest. Its worker accepts one queued call behind the active call. Each phase has 3,000 scheduled arrivals. A late start exceeded one arrival interval and can also appear among the refusals.

| Steady and recovery rate per stream | Steady late starts | Steady skips / refusals | Recovery skips / refusals | Stability confirmed after |
| ---: | ---: | ---: | ---: | ---: |
| 100/s | 13 | 0 / 9 | 0 / 5 | 6.99 s |
| 250/s | 28 | 7 / 32 | 2 / 15 | 2.40 s |
| 500/s | 27 | 17 / 34 | 30 / 33 | 1.40 s |
| 750/s | 30 | 47 / 28 | 38 / 40 | 0.93 s |
| 1,000/s | 314 | 41 / 223 | 39 / 196 | Unconfirmed |

At 1,000/s, steady p99 start delay was 1.80 ms. Worker wait and execution p99 among successes were 208 and 99 µs respectively. Late clients can issue several requests together. These distributions cannot attribute a particular refusal to a specific delay.

The 100/s control had a steady scheduled-to-reply p99 of 10.08 ms. The worker recorded 128 misses of the 1 ms deadline during steady traffic and 137 during recovery. The stream still met the relative stability criterion. Each 100-arrival window also lasts longer at lower rates, so confirmation times across rates measure different observation periods. Keep the queue bounded while investigating scheduling on dedicated CPUs.

### Fixed budget during recovery

The [budget check](../tests/README.md#fixed-latency-budgets) counts every scheduled arrival and any reported worker deadline miss. This trial used 1 ms as a diagnostic threshold to match the slow guest's configured deadline. The client clock starts at scheduled arrival, earlier than the worker clock. No release budget has been agreed.

Each run used 3,000 arrivals per phase on each of five streams, including one WIT JSON and one raw MessagePack stream. All streams burst at 30,000/s each. Run `make -s perf-burst SAMPLES=3000 RATE=1000 BUDGET_US=1000` for both local routes. Repeat `make -s docker-perf-burst SAMPLES=3000 RATE=100 BUDGET_US=1000` at 100 and 1,000/s per stream for the two-container test. These measurements used the shared Mac and Docker VM.

| Route and steady rate per stream | Runs | Steady arrivals meeting budget | Recovery arrivals meeting budget | Streams confirming relative recovery | Streams confirming 1 ms recovery |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct, 1,000/s | 1 | 14,457 / 15,000 | 14,516 / 15,000 | 5 / 5 | 5 / 5 |
| Proxy, 1,000/s | 1 | 14,437 / 15,000 | 14,745 / 15,000 | 5 / 5 | 5 / 5 |
| Mutual TLS, 100/s | 3 | 2,181 / 45,000 | 2,301 / 45,000 | 15 / 15 | 0 / 15 |
| Mutual TLS, 1,000/s | 3 | 29,536 / 45,000 | 22,762 / 45,000 | 8 / 15 | 0 / 15 |

At 100/s, the slow guest's recovery p50 client start delay was 1,044 µs, worker elapsed time 372 µs and guest execution 83 µs, using medians of run-level percentiles. Only 6 of 437 worker misses overlapped a start more than one 10 ms interval late. That definition of a late start misses delays long enough to exhaust a 1 ms client budget. A run can also meet the three-window rule while missing many other arrivals.

At 1,000/s, 200 of 592 steady slow-guest refusals involved a client more than one interval late. The five streams together met the budget on 3,013, 9,747 and 10,002 recovery arrivals out of 15,000 per run. Variation was substantial. Repeat with dedicated Linux CPUs and thread-level scheduling traces before attributing these delays to transport or changing the spin budget.

### Neighboring tenant

In two [private worker tests](../docker/README.md#isolated-workers), tenant A burst at 10,000 calls/s for 200 ms. It completed 1,146 and 1,139 of 2,000 arrivals, with the rest skipped. Tenant B verified 200 and 196 of 200 calls in the steady probes and all 200 in each overlapping probe. In the first run, A's first recovery reply arrived after 0.118 ms, before earlier calls drained at 0.204 ms. Both runs confirmed stability at about 400 ms. Longer trials with CPU and memory exhaustion remain open.

## Matched job rates

The earlier [background workload](#synchronous-calls-during-job-writes) ran nearly four times as many jobs per second in memory as in SQLite. It also restarted a client every 2,000 jobs. The [fixed-rate comparison](../tests/README.md#fixed-foreground-and-job-rates) keeps both clients connected and schedules 3,000 integer calls/s and 1,000 checked integer jobs/s. Each foreground run offers 10,000 calls with eight preconnected slots. The job client offers 3,334 jobs with four slots after filling the history. The proxy has one slot. All runs use fresh guest instances and local shared memory.

### Reading results during a write

The previous worker serialized every durable job operation, including reads, behind the same lock. Holding a separate SQLite write transaction and starting one new admission delayed three lookups of an already committed result by 399–420 ms, including CLI startup. All three admissions hit the SQLite busy timeout. With the new worker the same lookups took 18–23 ms. Each returned while SQLite was still locked and the pending admission succeeded after release. A separate Rust test pauses inside the admission and completion transactions and verifies visibility without a timing threshold.

Reading the history immediately increased polling in a 3,000-job development run to 8,970 reads. Waiting up to 10 ms for publication brought that to 3,000. The normal `job` command still defaults to immediate reads. A dedicated thread now handles bounded admissions and prioritized completions. It also reuses prepared statements. SQLite still synchronizes each commit.

### Native before and after

On the shared M1 Pro, four pairs alternated worker order and reversed the route order for the last two pairs. Both builds used the final Go generator and scheduler. The previous worker ignored the optional wait parameter. Medians of run-level percentiles are in microseconds. The serial comparison ran separately with 10,000 jobs per run on a full history.

| Serial SQLite jobs | Previous p50 / p99 / p99.9 | Updated p50 / p99 / p99.9 |
| --- | ---: | ---: |
| Checked admission | 216 / 651 / 1,872 | 208 / 645 / 1,440 |
| Through verified result | 341 / 885 / 2,947 | 315 / 845 / 2,051 |

Median worker CPU per 10,000 jobs fell from 4.73 to 4.44 seconds. The clients issued 42,694 and 40,000 timed reads respectively. In an earlier three-pair comparison before adding writer histograms, median time through the checked result went from 304 to 279 µs and CPU from 4.38 to 4.05 seconds.

| Same worker, SQLite | Foreground p50 / p99 / p99.9 | Checked calls | Skips | Refusals | Checked jobs | Job skips |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous direct | 52 / 715 / 10,207 | 38,435 | 1,565 | 0 | 12,745 | 591 |
| Updated direct | 52 / 825 / 13,250 | 38,821 | 1,179 | 0 | 12,920 | 416 |
| Previous proxy | 123 / 844 / 7,614 | 37,288 | 993 | 1,719 | 12,777 | 559 |
| Updated proxy | 115 / 539 / 4,749 | 37,862 | 1,095 | 1,043 | 12,929 | 407 |

**Direct foreground p99 regressed in three of four pairs.** The updated build completed more calls. No timed requests failed validation or timed out. The direct p99.9 ranged from 0.79 to 17.74 ms before and 10.62 to 28.80 ms after. Earlier quiet controls without job traffic ranged from 2.29 to 21.10 ms. Load, scheduling and storage still need separate attribution. Do not infer a deadline from the median or assume that a separate process guarantees isolation.

All 32 slowest updated direct calls retained across the four runs overlapped at least one of the eight slowest jobs in the same interval. In 21 of those calls, more than half of the round trip fell outside the worker's measured queue and execution interval. Across 12,924 admissions including warm-ups, 17 waited over 5 ms for the writer and 12 took over 5 ms to process. For completions the corresponding counts were 4 and 7. These histogram counts include time descheduled. Establishing causality requires thread and storage traces on the host.

### Linux VM CPU placement

The final worker ran in a network-disabled Docker container on the same Mac. Docker 29.10.2 reported LinuxKit 7.0.14 on arm64, ten virtual CPUs and 7.65 GiB of RAM. SQLite used the container filesystem. The foreground worker used CPUs 0–1, the proxy 4–5 and the foreground and job clients 6–7 and 8–9 respectively. A second worker either shared CPUs 0–1 or moved to 2–3. The VM controls how these vCPUs run on host cores.

Each row covers three 10,000-arrival runs. The middle run reversed route and layout order. Latencies are medians of run-level percentiles in microseconds. The job client offered 10,002 jobs across each active row. All job shortfalls were skipped starts. The one-slot proxy refused some foreground calls. No timed requests failed validation or timed out.

| Route and job placement | Foreground p50 / p99 / p99.9 | Checked calls | Skips | Refusals | Checked jobs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct, quiet | 176 / 2,271 / 10,221 | 28,774 | 1,226 | 0 | – |
| Direct, same worker | 127 / 1,123 / 6,920 | 29,386 | 614 | 0 | 9,314 |
| Direct, separate worker on shared CPUs | 132 / 525 / 6,299 | 29,268 | 732 | 0 | 9,494 |
| Direct, separate worker on split CPUs | 136 / 2,515 / 8,812 | 28,469 | 1,531 | 0 | 8,679 |
| Proxy, quiet | 255 / 742 / 5,703 | 24,069 | 718 | 5,213 | – |
| Proxy, same worker | 245 / 786 / 6,673 | 24,510 | 759 | 4,731 | 8,959 |
| Proxy, separate worker on shared CPUs | 274 / 1,033 / 8,966 | 22,911 | 1,121 | 5,968 | 8,617 |
| Proxy, separate worker on split CPUs | 265 / 861 / 7,183 | 23,981 | 1,097 | 4,922 | 8,778 |

Moving the second process to different vCPUs had opposite effects on the two routes. In the direct comparison, p99.9 delay before the client started a call rose from 11.38 to 23.80 ms. The quiet direct run also had a long tail. Keep placement explicit in the benchmark. Repeat with dedicated physical cores and trace scheduler delays and disk stalls before choosing a production layout.

## Standalone recovery cost

This earlier comparison predates the dedicated job writer and bounded result waits. It used the release binaries from the IPC review below as the baseline. The updated worker ran with default in-memory state and with SQLite enabled after a restart. All three used the same updated Go timing client, integer and WIT binaries, fresh guest instances and local shared memory on the M1 Pro described below. Each mode ran first, second and third once. Each cell reports the median of three run-level percentiles in microseconds, with 10,000 checked operations per run after one warm-up. The [test guide](../tests/README.md#storage-and-job-latency) describes the two-mode comparison.

### Serial calls and jobs

| Route | Prior worker p50 / p99 / p99.9 | Updated memory p50 / p99 / p99.9 | Recovered SQLite p50 / p99 / p99.9 |
| --- | ---: | ---: | ---: |
| Direct integer | 23 / 102 / 294 | 20 / 78 / 227 | 22 / 104 / 259 |
| Direct WIT JSON | 55 / 191 / 439 | 56 / 168 / 286 | 53 / 257 / 757 |
| Direct WIT MessagePack | 41 / 140 / 248 | 40 / 143 / 265 | 36 / 147 / 259 |
| Proxy integer | 101 / 219 / 344 | 108 / 343 / 838 | 106 / 289 / 1,008 |
| Proxy WIT JSON | 128 / 305 / 788 | 131 / 368 / 1,450 | 136 / 292 / 510 |
| Proxy WIT MessagePack | 118 / 323 / 1,123 | 119 / 720 / 2,267 | 122 / 282 / 461 |
| Direct job admission | 39 / 136 / 310 | 39 / 164 / 417 | 188 / 623 / 1,683 |
| Direct job through checked result | 74 / 248 / 602 | 74 / 294 / 1,419 | 302 / 803 / 2,360 |

Durable jobs pay for synchronous storage at admission and completion. A full history also requires eviction. Median worker CPU for 10,000 jobs through checked results rose from 1.51 to 4.21 seconds between the updated modes. Median peak worker RSS at the end of those runs rose from 20.7 to 23.9 MiB. Keep storage opt-in and measure it with the intended disk and job mix.

Synchronous invocation does no journal I/O. It still showed substantial variability. The prior worker's direct integer p99 ranged from 81 to 5,269 µs. Updated memory proxy MessagePack p99 ranged from 245 to 1,609 µs. All runs are included. The proxy integer p99 rose in both updated modes in this serial comparison. Treat that as a regression to investigate on an isolated host. These separate workloads do not measure interference from concurrent journal writes.

### Fixed arrivals at 3,000 per second

Each route ran independently with eight preconnected client handles. The proxy advertised one worker slot. Counts sum three 10,000-arrival runs on each of six routes. No requests failed output validation or timed out. A skipped start consumes an arrival without a request. All explicit refusals were on proxy routes.

| Mode | Checked successes | Skipped starts | Refusals | Direct integer p99 / p99.9 µs | Proxy integer p99 / p99.9 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Prior worker | 176,864 | 1,319 | 1,817 | 531 / 5,500 | 601 / 4,486 |
| Updated memory | 176,811 | 1,484 | 1,705 | 359 / 3,778 | 367 / 2,059 |
| Recovered SQLite | 177,160 | 1,052 | 1,788 | 517 / 3,137 | 482 / 1,824 |

The fixed-rate proxy results did not repeat the serial integer slowdown. Completion counts differ and the host was shared.

### Synchronous calls during job writes

The `--churn` test repeated the fixed-rate comparison with a second integer function on the same worker. One background client submitted jobs as quickly as it could check results. Timing started after history filled, so new submissions evicted earlier results. Three runs per mode used the same six foreground routes, starting with memory in runs one and three. The background rate is the median across 18 intervals and includes client restarts between batches.

| Mode | Background calls/s | Checked foreground successes | Skipped starts | Refusals | Direct integer p99 / p99.9 µs | Proxy integer p99 / p99.9 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Updated memory | 9,039 | 173,207 | 4,199 | 2,594 | 2,353 / 10,695 | 463 / 3,939 |
| Recovered SQLite | 2,328 | 172,972 | 4,655 | 2,373 | 1,584 / 12,230 | 471 / 5,803 |

Both modes showed worse direct tails under background load, with zero failed or timed-out foreground calls. The job rates differ by nearly fourfold. Compare each mode with its own quiet run. These figures cannot isolate the cost of SQLite. The shared CPU, IPC and scheduling paths still allow interference even though synchronous calls never query the database. Repeat at matched job rates and with OS scheduling traces on pinned Linux cores. Keep latency-sensitive work separate from sustained job traffic until that isolation is measured.

## Earlier IPC and worker review

### What changed

The worker and IPC crate share Rust types. The Go scheduler, connectors and CLI link the same IPC implementation through cgo. Keeping them in one build makes a coordinated ABI change testable. Deployment validation, admission and publication now live in [deployment.rs](../runtime/worker/src/deployment.rs). Load generation and output verification live in [benchmark.go](../control/cmd/was/benchmark.go). Both were previously mixed into the executable entry points.

| Finding | Change and operating consequence |
| --- | --- |
| A late reply could match a replacement client in a reused iceoryx2 slot. A test reproduced the previous caller's data reaching the new request. | The server closes its single response before waking the client. Both client paths wait for retirement and verify the original port ID. An abandoned request can still invalidate a replacement's reply. Report an unknown outcome and never replay it automatically. [Upgrade all local binaries together.](getting-started.md#upgrading-local-ipc) |
| Fast local calls paid for an extra task handoff while the listener was already spinning. A shared receive lock serialized waiting workers. | Give one short invocation a chance to finish during the existing 60 µs spin. Check arrivals first and transfer unfinished work to Tokio before parking. The guest still runs on its worker thread. Workers can now wait independently on a bounded queue. |
| Eight outstanding calls could require repeated native attachments because the Go transport retained four clients. | Retain up to eight idle handles per endpoint and 64 endpoints per transport. This consumes more of the worker's 32 client ports. Budget space for other processes and diagnostics. |
| Registry counts missed retiring pools. A dynamic update could replace a fenced periodic function without renewing its lease. | Reserve slots before preparation and hold them through teardown. Limit active slots to 128 and resident slots to 144 including updates. A full draining pool returns 503. Configured fenced names reject live replacement with 409 even after deletion. [Roll out those changes through worker configuration.](placement.md#periodic-execution) |
| The deployment journal omitted sensitive reads. | With `spiffe.audit_db`, scoped job and trace reads now persist a decision and result. A failed journal write withholds the data. Polling pays the synchronous SQLite cost. Ordinary invocations bypass the journal. [Audit scope and retention](workload-identity.md#audit-sensitive-reads) |

## Measurement method

Apple M1 Pro, 10 cores, 16 GiB, macOS 27.2.1, Rust 1.95.0 and Go 1.27.4. Release builds used the default Wasmtime backend, fresh state and no CPU pinning. The baseline was the working tree at the start of this review, including the staged work. The native comparison alternated original and updated binaries in three pairs, with the original first in pairs one and three. Each table reports the median of the three run-level percentiles in microseconds. The host was shared and the runs were short.

### Warm serial calls

Each route ran 10,000 timed calls to `inc` per build per pair after one warm-up. The updated serial harness also checked every result. The lease route includes renewal when due. It sends invocations directly to the selected worker.

| Local route | p50 before → after | p99 before → after | p99.9 before → after |
| --- | ---: | ---: | ---: |
| Direct A | 41.1 → 21.9 | 115.9 → 73.7 | 321.5 → 301.5 |
| Direct B | 42.1 → 21.6 | 115.1 → 76.7 | 252.9 → 277.2 |
| Scheduler proxy | 124.4 → 99.8 | 337.5 → 216.5 | 1,179.8 → 370.3 |
| Placement lease | 41.5 → 23.5 | 114.5 → 126.1 | 294.0 → 352.9 |

Docker Desktop 29.10.2 ran Linux containers on an internal bridge with 10 virtual CPUs, 7.65 GiB of VM memory and 256 MiB of shared memory per container. The test used anonymous HTTP on the bridge. Three original runs preceded the three updated runs, so these rows are descriptive. The separate mTLS and SPIFFE checks exercised correctness only.

| Docker route | p50 before → after | p99 before → after | p99.9 before → after |
| --- | ---: | ---: | ---: |
| Remote worker | 141.0 → 154.8 | 378.4 → 307.0 | 706.3 → 1,087.0 |
| Local proxy to remote worker | 274.7 → 293.5 | 633.4 → 592.9 | 1,245.6 → 1,617.8 |

### Structured calls

For each of three alternating pairs, both builds ran the same sensor component and the same Go verifier linked against their respective IPC libraries. The original CLI lacked structured output checks. The original worker and scheduler binaries were preserved. All 720,000 timed calls passed the JSON value or MessagePack byte comparison. The wide cases expand the request with the same result. The error cases return a typed error for reversed limits. Byte counts exclude transport envelopes.

| Route / encoding / case | Input → output bytes | p50 (µs) before → after | p99 (µs) | p99.9 (µs) |
| --- | ---: | ---: | ---: | ---: |
| direct / json / ok | 68 → 41 | 69.0 → 51.5 | 184.0 → 188.6 | 370.7 → 710.5 |
| direct / json / wide | 2116 → 41 | 80.4 → 54.8 | 291.5 → 238.5 | 616.3 → 454.7 |
| direct / json / err | 68 → 25 | 63.4 → 48.0 | 258.1 → 167.8 | 549.5 → 327.1 |
| direct / msgpack / ok | 10 → 8 | 56.7 → 42.4 | 223.4 → 152.0 | 1441.8 → 290.6 |
| direct / msgpack / wide | 38 → 8 | 56.4 → 43.4 | 237.7 → 258.2 | 619.0 → 1521.2 |
| direct / msgpack / err | 10 → 21 | 55.3 → 42.9 | 170.5 → 139.8 | 408.1 → 263.5 |
| proxy / json / ok | 68 → 41 | 159.9 → 144.5 | 436.4 → 349.8 | 2665.7 → 1255.0 |
| proxy / json / wide | 2116 → 41 | 167.5 → 156.1 | 473.1 → 431.1 | 1503.9 → 1811.5 |
| proxy / json / err | 68 → 25 | 160.9 → 137.0 | 442.8 → 360.5 | 2089.5 → 1694.0 |
| proxy / msgpack / ok | 10 → 8 | 144.6 → 126.6 | 306.1 → 307.0 | 1689.9 → 1247.8 |
| proxy / msgpack / wide | 38 → 8 | 147.5 → 129.2 | 393.8 → 467.3 | 1876.8 → 1413.3 |
| proxy / msgpack / err | 10 → 21 | 144.4 → 125.6 | 357.1 → 311.1 | 985.3 → 895.5 |

All 12 medians improved. Four p99 values and three p99.9 values rose, particularly the direct wide MessagePack tail. Run the entire matrix again under fixed-rate load on the target hardware before setting budgets.

### Fixed arrivals

One best-effort `inc` function, one execution slot, eight outstanding client calls, on-demand attachments and a proxy with capacity one. Three runs of 6,000 arrivals per row. The load generator skips an arrival if it has no free slot. A refusal comes from the service. Counts are totals across runs. Latencies cover successful calls from client start to reply and exclude the delay before the client starts. Both builds had zero transport failures and timeouts in these runs.

| Route and offered calls/s | Completed before → after | Skipped | Refused | p99 (µs) | p99.9 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct 3,000 | 17,842 → 17,791 | 158 → 209 | 0 → 0 | 1,140 → 527 | 5,587 → 13,434 |
| Proxy 3,000 | 17,526 → 17,471 | 270 → 269 | 204 → 260 | 383 → 343 | 9,294 → 2,711 |
| Direct 30,000 | 4,235 → 17,640 | 13,765 → 360 | 0 → 0 | 3,698 → 219 | 4,891 → 3,332 |
| Proxy 30,000 | 1,087 → 8,326 | 13,743 → 738 | 3,170 → 8,936 | 4,554 → 483 | 6,267 → 3,729 |

At 30,000/s the direct client made 499 → 21 attachment attempts during measured load. Mean worker CPU time per run fell from 0.421 to 0.290 seconds. Higher completion rates shifted some proxy overload from generator skips to explicit refusals. Mean worker CPU behind the proxy rose from 0.057 to 0.217 seconds while serving more calls.

**The tail still needs work.** At 3,000/s direct p99.9 worsened and both routes completed slightly fewer calls. The updated direct trials had 2.4–13.9 ms maximum attachment times and 6.1–7.2 ms p99.9 generator lag. Guest execution p99.9 stayed below 6 µs. These are separate distributions. They cannot establish which delay caused another. With 100 arrivals per run at 20/s, all calls completed but direct p99 rose from 1.19 to 1.63 ms. At this sample size p99 is only the second slowest call in each trial.

### Connection setup and resource use

The updated build ran two separate state checks at 3,000 arrivals/s, one with demand-driven client attachment and one with preconnection. Each used 10,000 arrivals per combination of fresh or reused core state, integer or byte payload, and direct or proxy routing.

| Setup | Attachments during load | Completed | Skipped | Refused | Failed or timed out |
| --- | ---: | ---: | ---: | ---: | ---: |
| On demand | 56 | 77,955 | 1,443 | 602 | 0 |
| Preconnected | 0 | 77,645 | 1,659 | 696 | 0 |

Preconnection moved setup costs out of the measured interval. Direct fresh integer p99.9 went from 6.38 to 11.47 ms and direct fresh byte p99.9 went from 15.41 to 6.16 ms. One run per configuration cannot distinguish a policy effect from host scheduling variation. Keep preconnection optional.

Over roughly five seconds with one idle function, worker CPU time including metrics collection was 29.5 ms before and 30.9 ms after. The updated worker's RSS grew 16 KiB across the sampled 6,500-call structured guest check. This short check cannot establish a long-term memory bound.

The worker's separate `async_logger_eval_bench` dropped zero records in a paced 50,000-record file run at 100,000/s. An unpaced 100,000-record file burst reported 62,532 drops. Track `was_log_drops_total` and use the journal for covered audit events. The logger benchmark measures producer calls, including drops, and cannot establish durable write throughput.

### Mixed load and recovery

The [mixed harness](../tests/README.md#mixed-load-and-recovery) ran five simultaneous clients against the updated build. Each row represents 50,000 scheduled arrivals. The steady and recovery rate was 1,000/s per stream. The burst offered 30,000/s per stream. During steady traffic a separate function was replaced and verified. Deployment took 23.8 ms on the direct run and 25.7 ms on the proxy run, including CLI startup.

| Route and phase | Completed | Client skips | Worker refusals | Proxy refusals | Slow guest misses of 1 ms deadline |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct steady | 49,051 | 840 | 109 | 0 | 44 |
| Direct burst | 6,096 | 37,116 | 6,788 | 0 | 50 |
| Direct recovery | 48,300 | 1,598 | 102 | 0 | 38 |
| Proxy steady | 47,768 | 1,668 | 19 | 545 | 28 |
| Proxy burst | 1,995 | 40,300 | 136 | 7,569 | 16 |
| Proxy recovery | 47,935 | 1,705 | 27 | 333 | 23 |

There were no unexpected outputs, transport errors or timeouts. All worker refusals were from the slow function's one-slot queue. Deadline misses are included in completed calls. The eight-slot proxy rejected work across the mix. Recovery used the same worker but fresh clients with one warm-up per stream, so the first instant of recovery is unknown.

In a separate diagnostic run, a 20 ms pause between scrapes yielded only four direct and three proxy observations during the burst. Launching the CLI and collecting each snapshot took 26–58 ms. Both observed a full slow queue. These samples help locate saturation but are too coarse to order individual wakeups and queue changes.

## Reproduce and qualify

Run the [native and Docker checks](../tests/README.md) before measuring. Use separate directories for the two release builds. With a reference supporting the full structured workload set, run the following from the candidate directory.

```sh
python3 tests/performance.py --reference /path/to/reference --samples 10000
make -s perf-state RATE=3000 >target/state.jsonl
python3 tests/state_cost.py --rate 3000 --preconnect >target/preconnected.jsonl
make -s perf-mixed SAMPLES=10000 RATE=1000 >target/mixed.jsonl
python3 tests/mixed.py --samples 5000 --rate 1500 --sample-ms 20 >target/timeline.jsonl
python3 tests/isolation_cost.py --storage sqlite --mode same --rate 3000 --job-rate 1000 --ipc-timing >target/ipc.jsonl
make -s perf-burst SAMPLES=10000 RATE=1000 >target/continuous.jsonl
make -s docker-perf-burst SAMPLES=10000 RATE=1000 >target/continuous-tls.jsonl
```

For the fixed-arrival pairs, start a worker with one best-effort `inc` function and a scheduler pointing to it with capacity one. Run `target/was -node shm://NAME -rate 3000 -in-flight 8 -n 6000 bench inc 42` against each endpoint, then repeat at 30,000/s and at 20/s with 100 arrivals. Keep the start delay, skips, refusals and successful round trips together.

The [remaining release work](readiness.md) includes controlled Linux scheduling measurements, repeated restore drills and delivery tests with real effect sinks. Keep storage and identity-provider requests off the synchronous invocation path.

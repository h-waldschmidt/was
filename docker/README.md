# Docker quick start

From the repository root, build the test clients and start two workers on an internal network. No fixed subnet, host ports or credentials are needed. Anonymous HTTP is enabled for this example.

```sh
docker compose -f docker/compose.yaml --profile tools build
docker compose -f docker/compose.yaml up -d
docker compose -f docker/compose.yaml run --rm cli -node worker-a:8081 call upper hello
docker compose -f docker/compose.yaml run --rm cli -node scheduler:8080 invoke inc 41
docker compose -f docker/compose.yaml run --rm shm-client -node shm://a invoke inc 41
docker compose -f docker/compose.yaml down -v
```

Expect `HELLO`, `42` and `42`. The first two calls use the bridge. The last client shares worker A’s IPC namespace and volume. The cleanup command discards that volume.

The example resolves each service name to one address at startup. Restart long-running clients after replacing a container if its address changes. Use certificate-covered IPs for [remote TLS](../docs/getting-started.md#remote-access).

See [event sources](../docs/connectors.md) for the broker stack and [monitoring](../monitoring/README.md) for the dashboard. For automated checks, run `make docker-e2e` and `make docker-perf`.

## Isolated workers

Run two workers with the same local address and different deployments. Each container has a private IPC namespace, a read-only root filesystem, no network and limits of one CPU, 512 MiB of memory and 128 processes or threads.

```sh
docker compose -p was-private -f docker/tenants.yaml up -d --build --wait
docker compose -p was-private -f docker/tenants.yaml exec tenant-a target/was -node shm://worker deploy calc target/increment.wasm
docker compose -p was-private -f docker/tenants.yaml exec tenant-b target/was -node shm://worker deploy calc target/square.wasm
docker compose -p was-private -f docker/tenants.yaml exec tenant-a target/was -node shm://worker invoke calc 10
docker compose -p was-private -f docker/tenants.yaml exec tenant-b target/was -node shm://worker invoke calc 10
docker compose -p was-private -f docker/tenants.yaml down
```

Expect 11 from A and 100 from B. Run `make test-tenants` to check job lookups, traces, deletion and worker failure as well. The test drives A from 1,000 to 10,000 scheduled calls/s for 200 ms, then back to 1,000/s. Two 200-call probes measure B during A’s steady and burst intervals. Both workers must return the correct result for their own deployment and reconcile the requests against their own counters. The test reports skips, refusals and latency without imposing a timing threshold on shared CI hosts.

The `tenant-test` image adds a [pressure fixture](../tests/fixtures/pressure.cpp) to the runtime. In a second test A runs four guest threads on its one-CPU quota. Each call grows memory to 16 MiB, checks zeroed pages, touches them, verifies that further growth fails and runs a bounded CPU loop. A receives 5,000 scheduled calls at 1,000/s with 12 client slots. B receives three 1,500-call probes at 500/s before, during and after the load. The CLI runs inside each tenant’s quota.

Run `python3 tests/tenants.py --max-queue-us 5000` to repeat with a 5 ms [queue limit](../docs/getting-started.md#bound-queue-wait) on A. The test checks that observed timeouts reconcile with queue expirations, every successful reply has the expected output, and queues drain without guest traps or reset errors. Compare successful calls, skips, refusals, timeouts and scheduled-to-reply latency together. The 10 ms budget on A and 1 ms budget on B are diagnostic. CPU quotas allow scheduling delays on a shared host. This test exercises the guest memory ceiling and leaves container OOM recovery untested.

This setup assumes a trusted operator. Anyone with Docker access can control both workers. The local API trusts callers inside the container. Keep Docker access and worker shells restricted to operators.

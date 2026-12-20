# Monitoring

## Local dashboard

```sh
docker compose -f docker/compose.yaml -f docker/monitoring.yaml up -d --build
docker compose -f docker/compose.yaml exec worker-b target/was -node worker-a:8081 -n 10000 bench inc 41
```

Open [Grafana](http://127.0.0.1:3000/d/was-runtime). After two or more scrapes, look for a burst on worker A. Stop with `docker compose -f docker/compose.yaml -f docker/monitoring.yaml down -v`.

Prometheus scrapes numeric metrics. Invocation traces live in a bounded worker ring. Async JSON logs go to stderr or a file. The dashboard stack does not collect those logs. See [trace a call](../docs/functions.md#trace-and-log-a-call) for correlation by trace ID.

The failure panel separates guest traps, full queues and [queue timeouts](../docs/getting-started.md#bound-queue-wait). A timeout counts as admitted work even though the guest never ran. Compare these rates with the caller’s scheduled arrivals, skips and completed replies. A lower p99 among successful replies can coincide with more dropped work.

## Remote workers

For a local check, run `target/was -node shm://a metrics` and
`target/was -node shm://a traces` on worker A's host. The example workers
only expose shared memory. Prometheus needs the optional HTTP listeners
to scrape from a separate machine.

The following setup uses plaintext on an isolated test network. For a shared network, configure [TLS and access tokens](../docs/getting-started.md#remote-access) and set Prometheus `scheme: https`, `tls_config` and `authorization.credentials_file` with the data token.

1. On each worker host, run `make build` and copy its example configuration.
   Add a top-level `listen` field using that host's actual private IP and
   port, for example `"listen": "192.168.10.21:8081"` on A and
   `"listen": "192.168.10.22:8082"` on B. Add `"allow_anonymous":true`. Start each worker with
   `target/release/was-node path/to/config.json` from the repository root.
   Restrict access to trusted hosts. The listener also exposes unauthenticated
   invocation and trace endpoints.
2. On the monitoring machine, replace both example `192.0.2.x` targets
   in [prometheus.yml](prometheus.yml) with the workers' private IP and port
   pairs. Verify connectivity with `curl http://192.168.10.21:8081/metrics`
   using A's actual address.
3. From the repository root, start the collectors with Docker Compose.

```sh
docker compose -f monitoring/compose.yaml up -d
```

Open [Grafana](http://127.0.0.1:3000/d/was-runtime) and allow 20 seconds for rates to appear.
Both scrape targets should read 1. Each example schedules `tick` every 10 ms,
so expect roughly 100 invocations per second per node while idle.
If a target reads 0, inspect [scrape errors](http://127.0.0.1:9090/targets).
The Compose ports bind to localhost and Grafana allows anonymous viewing.

Prometheus samples every five seconds. The last-value panels can miss spikes
and retain the last observation while idle. The peak panel retains the
worker's maximum until restart. Compare benchmark runs with monitoring off
to measure its cost.

To stop monitoring and discard its local history, run
`docker compose -f monitoring/compose.yaml down -v`.

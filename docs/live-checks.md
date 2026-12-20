# Live infrastructure checks

Use disposable services and synthetic data on an isolated Linux test machine. These checks complement the fast failure tests in [the test guide](../tests/README.md). Run from the repository root.

## Workload identity

Use the Linux SPIRE release matching the container architecture. Supply its extracted binary directory. The test creates a private Docker bridge and two containers. The authority, proxy and worker share one container. The caller has a separate Workload API and its own identity in the other.

```sh
image=$(docker build -q --target integration .)
python3 tests/spire.py /path/to/spire/bin "$image"
```

The test uses temporary join tokens, the authority’s trust bundle and [Unix executable selectors](https://github.com/spiffe/spire/blob/main/doc/plugin_agent_workloadattestor_unix.md). The probe checks every successful guest result, a denied function, rotation of both peers, loss of the authority, certificate expiry and recovery after restart.

With SPIRE 1.16.1 and 20-second workload certificates on WSL2, one run verified 442 replies. The median TLS handshake took 962 µs. A request on a new connection took 1,923 µs at the median, compared with 638 µs on a reused connection. These are local container timings.

## Logs and traces

Build the worker and guest, pull the two test images and provide the Collector Contrib binary. The test uses random loopback ports.

```sh
make build telemetry
docker pull grafana/loki:3.5.5
docker pull grafana/tempo:2.9.0
python3 tests/collector.py /path/to/otelcol-contrib
```

The test passed with Collector Contrib 0.167.0. It retrieved the parent-linked span from Tempo and its redacted warning from Loki. Queries with another tenant returned no matching data. Missing tenant headers were rejected.

The collector assigns the tenant. A tenant header alone cannot authenticate a user. Keep the receiver private, restrict backend access to trusted gateways and qualify retention, access policy and sustained load in the deployment. Run `make test-otlp` separately to check stalled and failing collectors.

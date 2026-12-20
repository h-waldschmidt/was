# Is a cluster worth running?

Keep standalone installation as the default. A Kubernetes Deployment replaced a lost process and a Lease rejected a stale update. Neither operation restored an in-memory revision. Keep invocation placement and admission inside WAS.

## Run the exercise

Use a disposable single-node kind cluster and a private kubeconfig. The test uses a new namespace, a local image, no Service and no API credential in the workload. It requires Docker, kind, kubectl and Python.

```sh
export KUBECONFIG="$(mktemp -d)/study.yaml"
study=was-study-$(date +%s)
kind create cluster --name "$study" --wait 120s
docker build --target runtime -t "$study:local" .
kind load docker-image "$study:local" --name "$study"
python3 tests/kind_study.py "$study" "$study:local"
kind delete cluster --name "$study"
```

The test launches the same worker, local scheduler and benchmark client in each environment. It checks every result, replaces increment with square, drains the worker, verifies refusal, then restarts the container or deletes the pod. A successful response from the original increment function establishes recovery. This checks seed recovery only.

## One WSL2 comparison

Kind 0.33.0, Kubernetes 1.37.0, Docker Desktop, eight virtual CPUs. Each workload had two CPUs, 512 MiB of memory and a 256 MiB shared memory limit. Each row covers 50,000 serial calls through the local proxy.

| Setup | Ready | Recovery | p50 | p99.9 | Idle memory | Loaded memory | Idle CPU | Loaded CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Docker | 594 ms | 349 ms | 353 µs | 583 µs | 11 MiB | 24 MiB | 1% | 197% |
| kind | 916 ms | 962 ms | 364 µs | 559 µs | 728 MiB | 738 MiB | 9% | 197% |

Readiness includes command startup and the first checked call. The cluster was already running. Resource snapshots use Docker stats for the container or the entire kind node, including its control plane. CPU uses 100% per logical core. Two trials gave similar warm latency. The measurements do not establish a speed advantage for either environment.

## Operating decision

Use a cluster when automated process replacement and existing cluster operations justify the idle cost. CPU autoscaling reacts after load arrives and cannot guarantee a queue deadline. Keep capacity available for short bursts. Qualify any scaling policy with sustained load, replica startup and drain time before enabling it.

The study checks Kubernetes resource version conflicts. A Lease alone cannot stop a disconnected process from producing an external effect. The effect receiver must reject stale ownership. No Kubernetes library is needed in the invocation path.

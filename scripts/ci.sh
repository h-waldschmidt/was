#!/usr/bin/env bash
# From the repository root, run bash scripts/ci.sh [path-to-base-checkout].
set -euo pipefail

# Direct Python checks start workers too. Keep them out of deployment logs,
# collectors, native caches and credential stores.
for key in "${!WAS_@}" "${!SPIFFE_@}"; do
    unset "$key"
done
unset CARGO_BUILD_TARGET
export CARGO_TARGET_DIR=target

os=$(uname -s)
if [[ $os != Linux && $os != Darwin ]]; then
    echo "CI requires Linux or macOS" >&2
    exit 2
fi
if (( $# > 1 )) || { (( $# == 1 )) && [[ $os != Linux || ! -f $1/Makefile || $1 -ef . ]]; }; then
    echo "Supply at most one separate base checkout on Linux" >&2
    exit 2
fi

export GOFLAGS=-tags=zmq CARGO_PROFILE_DEV_DEBUG=0
make unit lint
if [[ $os == Linux ]]; then
    cargo test --locked --features wasi --bin was-node -- wasi::
fi
make e2e test-recovery test-webhooks test-rollout test-routing
make -s perf SAMPLES=100 > target/local.jsonl
python3 tests/performance.py --samples 100 --local target/local.jsonl

if [[ $os == Linux ]]; then
    make memory test-otlp test-sensor
    make -s perf-state SAMPLES=100 RATE=250
    make -s perf-payload SAMPLES=100 RATE=250
    make -s perf-recovery SAMPLES=100
    python3 tests/isolation_cost.py --samples 100 --rate 250 --job-rate 100 \
        --storage sqlite --mode same --routes direct --abis i32 wit raw
    make -s perf-sensor SAMPLES=100 > target/sensor.jsonl
    python3 tests/performance.py --samples 100 --sensor target/sensor.jsonl
    make -s perf-mixed SAMPLES=100 RATE=250
    python3 tests/mixed.py --continuous --ipc-timing --samples 400 --rate 500 --budget-us 1000

    docker compose -f docker/compose.yaml config --quiet
    make docker-e2e
    make -s docker-perf-burst SAMPLES=400 RATE=500 BUDGET_US=1000
    make test-tenants
    make -s docker-perf SAMPLES=100 > target/network.jsonl
    python3 tests/performance.py --samples 100 --network target/network.jsonl
    make brokers test-delivery

    if (( $# == 1 )); then
        python3 -u tests/performance.py --samples 10000 --reference "$1"
    fi
fi

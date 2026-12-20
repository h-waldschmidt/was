# syntax=docker/dockerfile:1
FROM golang:1.27.5-bookworm AS go-toolchain
FROM rust:1-bookworm AS build-env

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang lld make cmake libzmq3-dev pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=go-toolchain /usr/local/go /usr/local/go
ENV PATH="/usr/local/go/bin:${PATH}"

WORKDIR /src

FROM build-env AS builder
COPY Cargo.toml Cargo.lock Makefile ./
COPY runtime/ runtime/
COPY control/ control/
COPY examples/ examples/

# Bookworm's Clang 14 uses the draft spelling for C++23.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/root/go/pkg/mod,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    make -B WASM_STD=c++2b examples && \
    make GOFLAGS=-tags=zmq cli node test-zmq && \
    mkdir -p /out/release && \
    cp target/release/was-node /out/release/ && \
    cp target/was target/was-scheduler target/was-connector \
       target/increment.wasm target/square.wasm target/simd.wasm \
       target/spin.wasm target/upper.wasm /out/

FROM debian:bookworm-slim AS runtime-base

RUN apt-get update && apt-get install -y --no-install-recommends \
    libzmq5 ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
RUN useradd --system --no-create-home --uid 10001 --user-group was && \
    install -d -o was -g was -m 0700 /tmp/iceoryx2

FROM runtime-base AS runtime
COPY --from=builder /out/ /app/target/
COPY --from=builder /src/examples/a.json /src/examples/b.json /src/examples/scheduler.json \
    /src/examples/spiffe-proxy.json /src/examples/spiffe-worker.json /src/examples/tenant.json /app/examples/

USER was
ENTRYPOINT ["/app/target/release/was-node"]

# The WIT fixture is an independent workspace. Worker and CLI changes
# should not invalidate the target installation or the component build.
FROM build-env AS component-example
RUN rustup target add wasm32-wasip2
COPY Makefile ./
COPY examples/sensor-summary/ examples/sensor-summary/
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target/guests,sharing=locked \
    make sensor

FROM build-env AS load-fixture
COPY Makefile ./
COPY tests/fixtures/work.cpp tests/fixtures/pressure.cpp tests/fixtures/
RUN make WASM_STD=c++2b target/work.wasm target/pressure.wasm

FROM runtime AS tenant-test
COPY --from=load-fixture /src/target/pressure.wasm /app/target/

FROM builder AS identity-test
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/root/go/pkg/mod,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    make identity-test && cp target/identity-test /identity-test

# Keep test tools out of the runtime and cache them across binary changes.
FROM runtime-base AS integration
RUN apt-get -o Acquire::Retries=3 update && \
    apt-get -o Acquire::Retries=3 install -y --no-install-recommends python3 openssl curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=runtime /app/ /app/
COPY --from=identity-test /identity-test /app/tests/identity-test
COPY --from=component-example /src/target/sensor-summary.wasm /app/target/
COPY examples/sensor-summary/input.json /app/examples/sensor-summary/input.json
COPY --from=load-fixture /src/target/work.wasm /app/target/
COPY tests/remote.py tests/harness.py tests/remote-tls.py tests/tls_peer.py \
    tests/isolation_cost.py tests/mixed.py tests/sensor.py /app/tests/
RUN chown was:was /app/target
USER was
ENTRYPOINT ["sleep", "infinity"]

FROM runtime AS default

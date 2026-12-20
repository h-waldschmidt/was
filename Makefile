WASM_CXX ?= clang++
WASM_STD ?= c++23
export GOCACHE ?= $(CURDIR)/target/go-cache

SAMPLES ?= 10000
RATE ?= 0
JOB_RATE ?= 1000
BENCH_BUDGET = $(if $(BUDGET_US),--budget-us "$(BUDGET_US)")

# Tests start their own services. Never inherit a deployment's keys, broker
# passwords, log destinations or native-code cache.
unexport $(filter WAS_%,$(.VARIABLES))

.PHONY: build examples cli node test unit e2e perf bench stress docker-e2e docker-perf brokers lint
build: examples cli node

examples: target/increment.wasm target/square.wasm target/simd.wasm target/spin.wasm target/upper.wasm
EXPORTS = -Wl,--export=run
target/simd.wasm: FEATURES = -msimd128
target/upper.wasm: EXPORTS = -Wl,--export=alloc -Wl,--export=run_bytes
target/%.wasm: examples/%.cpp Makefile
	mkdir -p target
	$(WASM_CXX) --target=wasm32 -std=$(WASM_STD) -O2 -nostdlib $(FEATURES) -Wl,--no-entry $(EXPORTS) -o $@ $<

# cgo does not track changes to external archives when caching builds.
# Compute the archive checksum at recipe execution time (after libwas_ipc.a is built).
export GOFLAGS
IPC_GO = CGO_CFLAGS="$(CGO_CFLAGS) -DWAS_IPC_REV=$$(cksum ../target/release/libwas_ipc.a | cut -d' ' -f1)" go
cli: target/release/libwas_ipc.a
	cd control && $(IPC_GO) build -o ../target/was ./cmd/was
	cd control && $(IPC_GO) build -o ../target/was-scheduler ./cmd/was-scheduler
	cd control && $(IPC_GO) build -o ../target/was-connector ./cmd/was-connector

# Keep the integration binaries on the same IPC revision and build cache as the CLI.
.PHONY: test-zmq identity-test
test-zmq: target/release/libwas_ipc.a
	cd control && $(IPC_GO) test -count=1 -tags zmq -run TestZMQ ./internal/connector

identity-test: target/release/libwas_ipc.a
	cd control && $(IPC_GO) test -tags integration -c -o ../target/identity-test ./cmd/was-scheduler

target/release/libwas_ipc.a: runtime/ipc/src/lib.rs runtime/ipc/Cargo.toml Cargo.toml Cargo.lock
	cargo build --locked --release -p was-ipc

node:
	cargo build --locked --release

test: unit e2e test-recovery test-webhooks test-rollout test-routing

.PHONY: test-recovery test-webhooks test-rollout test-upgrade perf-recovery perf-isolation perf-payload
test-recovery: build
	python3 tests/recovery.py

test-webhooks: build
	python3 tests/webhooks.py

test-rollout: build
	python3 tests/rollout.py

.PHONY: test-routing
test-routing: build
	python3 tests/build_routing.py

test-upgrade: build
	python3 tests/upgrade.py "$(PREVIOUS_TARGET)"

perf-recovery: build sensor
	python3 tests/recovery_cost.py --samples "$(SAMPLES)" --rate "$(RATE)"

perf-isolation: build
	python3 tests/isolation_cost.py --samples "$(SAMPLES)" --rate "$(if $(filter 0,$(RATE)),3000,$(RATE))" --job-rate "$(JOB_RATE)"

perf-payload: build
	python3 tests/payload_cost.py --samples "$(SAMPLES)" --rate "$(RATE)"

unit: target/release/libwas_ipc.a
	python3 -m unittest discover -s tests
	cargo test --locked --release --workspace
	cd control && $(IPC_GO) test -count=1 ./...

lint: target/release/libwas_ipc.a
	cargo fmt --all --check
	cargo clippy --locked --release --workspace --all-targets -- -D warnings
	cd control && go mod verify && go vet ./... && $(IPC_GO) test -race -count=1 ./...
	cd control && files=$$(gofmt -l .) && if test -n "$$files"; then echo "Run gofmt on $$files"; exit 1; fi

target/counter.wasm target/work.wasm target/pressure.wasm: target/%.wasm: tests/fixtures/%.cpp Makefile
	mkdir -p target
	$(WASM_CXX) --target=wasm32 -std=$(WASM_STD) -O2 -nostdlib -Wl,--no-entry -Wl,--export=run -o $@ $<

e2e: build target/counter.wasm
	python3 tests/e2e.py

bench: perf
perf: build
	python3 tests/e2e.py --samples "$(SAMPLES)"

stress: build
	python3 tests/admission-load.py
	python3 tests/fd-pressure.py

docker-e2e docker-perf:
	python3 tests/containers.py $(@:docker-%=%) --samples "$(SAMPLES)"

brokers: build
	python3 tests/brokers.py

.PHONY: test-delivery
test-delivery: build
	python3 tests/broker_delivery.py

.PHONY: test-tinygo
test-tinygo: build
	python3 tests/tinygo.py

.PHONY: telemetry memory test-otlp perf-otlp
test-otlp: build telemetry
	python3 tests/otlp.py

perf-otlp: build
	python3 tests/otlp.py --samples "$(SAMPLES)"

memory: build telemetry
	python3 tests/structured.py

telemetry:
	cargo build --locked --manifest-path control/cmd/was/templates/telemetry/Cargo.toml --target-dir target/guests --release --target wasm32-unknown-unknown
	cp target/guests/wasm32-unknown-unknown/release/telemetry.wasm target/

.PHONY: sensor test-sensor perf-sensor perf-state perf-mixed perf-burst docker-perf-burst
sensor:
	cargo build --locked --manifest-path examples/sensor-summary/Cargo.toml --release --target-dir target/guests --target wasm32-wasip2
	cp target/guests/wasm32-wasip2/release/sensor_summary.wasm target/sensor-summary.wasm

test-sensor: build sensor
	python3 tests/sensor.py

perf-sensor: build sensor
	python3 tests/sensor.py --samples "$(SAMPLES)" --rate "$(RATE)"

perf-mixed: build sensor target/work.wasm
	python3 tests/mixed.py --samples "$(SAMPLES)" --rate "$(RATE)" $(BENCH_BUDGET)

perf-burst: build sensor target/work.wasm
	python3 tests/mixed.py --continuous --samples "$(SAMPLES)" --rate "$(RATE)" $(BENCH_BUDGET)

docker-perf-burst:
	python3 tests/containers.py burst --samples "$(SAMPLES)" --rate "$(if $(filter 0,$(RATE)),1000,$(RATE))" $(BENCH_BUDGET)

perf-state: build
	python3 tests/state_cost.py --samples "$(SAMPLES)" --rate "$(RATE)"

.PHONY: test-tenants
test-tenants:
	python3 tests/tenants.py

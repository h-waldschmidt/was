# Structured functions and guest imports

## Build a WIT component

The [sensor summary](../examples/sensor-summary/) shows a complete example. To start from a smaller function with a pair of integers, use the [local worker](getting-started.md#build-tools) and run

```sh
rustup target add wasm32-wasip2
target/was -abi wit init add
make -C add
target/was deploy add add/target/wasm32-wasip2/release/add.wasm
target/was describe add
target/was call add "$(cat add/input.json)"
```

Edit `wit/function.wit` and implement the generated Rust trait in `src/lib.rs`. The worker reads the compiled interface at deployment. Inspect `abi: wit` and the export, input and output types under `schema`. The worker checks input types and ranges before entering the guest. Use [`-require-same-interface`](recovery.md#guard-a-deployment) on replacements to check the export and declared types.

* Export one top-level function with one argument and one return value. Use bool, s32, u32, s64, u64, enums, records and tuples. Outputs may include results. The expanded type tree has a budget of 128 nodes, depth eight and an 8 KiB description.
* Use `call` for JSON objects and `raw` for MessagePack arrays in record field order. Tuples are arrays and enum cases are strings. Results use a single key, `ok` or `err`. A returned error case is a successful guest call. Invalid input returns HTTP 422 and increments `was_invalid_inputs_total`. Traps also return 422 and have a separate counter.
* Components use the on-demand invocation path. The current profile supports up to two core instances sharing a budget of one memory and one table. It supplies no WASI services or guest imports. Periodic calls and pipelines remain limited to core modules.
* Each invocation gets a fresh store and instance from the Wasmtime pool, with fuel, a wall-time limit and at most 16 MiB of linear memory. The worker shares compiled code and linking information. It decodes the wire format into typed values and encodes the result. Dynamic conversion and instantiation still allocate.

## Send binary data

Use `target/was raw NAME < input.bin > output.bin` or `POST /raw/{name}` with `Content-Type: application/octet-stream` for a synchronous byte function. Successful responses contain the guest bytes alone. The CLI writes errors to stderr. Use `-trace` and inspect `was traces` for timing and correlation. Core byte functions receive the raw payload unchanged. WIT functions use the MessagePack mapping above.

## Generate a JSON core module

Start the [local example](getting-started.md#build-tools) with `target/release/was-node examples/a.json`. In another terminal, generate a Rust project and deploy it.

```sh
rustup target add wasm32-unknown-unknown
target/was -abi json init readings
make -C readings
target/was deploy summary readings/target/wasm32-unknown-unknown/release/readings.wasm
target/was describe summary
target/was -trace call summary "$(cat readings/input.json)"
```

The [template](../control/cmd/was/templates/telemetry) reads a batch of four sensor values and counts readings outside an inclusive range.

```json
{"sensor":17,"readings":[15,21,24,31],"limits":{"low":18,"high":28}}
```

The resulting `output_payload` is a JSON string containing `sensor=17`, `outside=2`, `sum=91`, the invocation ID and, for traced calls, the trace ID. Use `jq '.output_payload | fromjson'` to inspect it. Missing fields, unknown fields, wrong types, reversed limits and invalid JSON trap in this example. The worker returns 422.

Edit `src/types.rs` to change the contract. Schemars generates JSON Schema for input and output at build time. Rust’s Serde derives decode and encode those same types inside the guest. The example uses fixed input and output buffers. Increase the output capacity if you extend the response.

The worker reads one optional `was.schema` custom section at deployment, limited to 8 KiB. It checks the metadata shape and exposes it through `GET /functions`, `was list` and `was describe`. This is a guest declaration. The worker does not validate arbitrary guest behavior against it. Treat descriptions supplied by other teams as untrusted data.

## Where the copies happen

* `run(i32) -> i32` passes the argument and result as WebAssembly scalar values. Transport framing and JSON handling still have a cost.
* For `run_bytes`, the worker queues the raw body or the decoded UTF-8 string from `was call`. The worker calls guest `alloc(len)`, checks the range and copies the input once into guest linear memory. An empty input uses pointer and length zero.
* The guest returns a packed 64-bit value with the output pointer in the high 32 bits and length in the low 32 bits. The worker checks bounds and copies the result once into owned memory before calling optional `dealloc` for the input. The guest owns separate output storage. Each direction is limited to 64 KiB.
* Shared memory carries request and reply frames between processes. Guest memory remains private. JSON escaping, IPC or HTTP framing and guest parsing can add copies beyond those two transfers.

## Trace and log a call

For core modules the default Wasmtime worker exposes these imports in the `was` namespace. The JSON template includes [Rust wrappers](../control/cmd/was/templates/telemetry/src/was.rs) and [example calls](../control/cmd/was/templates/telemetry/src/lib.rs). Upgrade workers before deploying a guest that imports `trace_id` or `log_level`. WIT components use a separate interface.

| Import | Contract |
| --- | --- |
| `invocation_id() -> i64` | Worker-local invocation ID, matching the response’s `id`. It can repeat after restart. |
| `trace_id(ptr: i32, capacity: i32) -> i32` | Writes 32 lowercase hexadecimal ASCII bytes without a terminator. Returns 32 on success, 0 if absent, −1 for a short or invalid destination. No partial writes. Treat trace IDs as untrusted correlation data. |
| `log_level(level: i32, ptr: i32, len: i32) -> i32` | Levels 0 through 4 correspond to trace, debug, info, warn and error. Returns 1 for queued, 0 when disabled, filtered, exhausted or dropped, −1 for a bad level or invalid checked input. |
| `log(ptr: i32, len: i32) -> i32` | Equivalent to `log_level` at info. Both imports share a budget of four UTF-8 messages per invocation, 1–256 bytes each. |
| `env_get(key, key_len, value, capacity) -> i32` | Read a configured key with the explicit `env` capability. |

Start the worker with `WAS_LOG=json` or `WAS_LOG_FILE=target/events.jsonl`. A reading outside the limits emits a warning through the async logger. Set `WAS_GUEST_LOG_LEVEL=warn` to keep warnings and errors. The default is `trace`. The worker skips filtered guest messages before copying their text. The threshold leaves invocation records unchanged. The worker adds the node, function, invocation ID and optional trace ID. Keep secrets out of guest messages.

```sh
trace=$(target/was -trace call summary "$(cat readings/input.json)" | jq -r .trace_id)
target/was traces | jq --arg id "$trace" '.[] | select(.trace_id == $id)'
jq --arg id "$trace" 'select(.trace_id == $id)' target/events.jsonl
```

Run the last command only for file logging. `was logs` reads recent invocation traces. Guest messages go to the configured logging sink.

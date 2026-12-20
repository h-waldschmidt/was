# Summarize four sensor readings

The [WIT contract](wit/sensor.wit) defines a sensor ID, four signed readings and an inclusive range. The [function](src/lib.rs) returns the sum and the number of readings outside the range. Sensor 17 reports 15, 21, 24 and 31. With limits of 18 and 28 the sum is 91 and two readings are outside.

From the repository root, install the [build tools](../../docs/getting-started.md#build-tools) and run

```sh
rustup target add wasm32-wasip2
make build sensor
target/release/was-node examples/sensor-summary/worker.json
```

In another terminal, inspect the deployed types and send the [sample input](input.json).

```sh
target/was -node shm://sensors describe summary
target/was -node shm://sensors call summary "$(cat examples/sensor-summary/input.json)" | jq '.output_payload | fromjson'
```

Expected result

```json
{"ok":{"sensor":17,"outside":2,"sum":91}}
```

Try exchanging the limits. The function returns `{"err":"reversed-limits"}`. Sending only three readings fails validation before guest execution.

## Send the same batch as MessagePack

The binary request uses arrays in WIT field order. The following ten bytes encode `[17,[15,21,24,31],[18,28]]`. The response encodes `{"ok":[17,2,91]}`.

```sh
python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex("93 11 94 0f 15 18 1f 92 12 1c"))' |
  target/was -node shm://sensors raw summary | od -An -tx1
# 81 a2 6f 6b 93 11 02 5b
```

For an existing worker, deploy `target/sensor-summary.wasm` with `target/was deploy summary target/sensor-summary.wasm`. See [component support](../../docs/functions.md) for type limits and how to generate a new project.

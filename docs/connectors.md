# Event source quick starts

Build with `make build` and run `target/release/was-node examples/a.json`. In a second terminal, use the commands below from the repository root. Unless specified, the target is `shm://a`. Run one consumer at a time and stop it with Ctrl+C to see delivery counts. Check results with `target/was logs upper`.

For a Docker-only stdin test, start the [worker stack](../docker/README.md) and pipe an event to the shared-memory connector.

```sh
printf 'hello\n' | docker compose -f docker/compose.yaml run --rm -T connector
```

## Standard input, cron and webhooks

```sh
printf 'one\ntwo\n' | target/was-connector -function upper
target/was-connector -broker cron -schedule '@every 1s' -payload tick -function upper
target/was-connector -broker http -listen 127.0.0.1:8090 -function upper
```

For the webhook, publish from another terminal with `curl -fsS --data hello http://127.0.0.1:8090/publish`. Inspect failures at `/dlq`. Both queues are in memory by default. See [network credentials](getting-started.md#send-events) before exposing any endpoint.

Without `-queue-dir`, HTTP 202 indicates acceptance into a volatile queue. Process exit can lose accepted events and dead letters even if the worker has storage enabled. Drain the connector and save dead letters before switching modes.

## Durable webhooks

Stop the volatile listener. On a trusted development host, give the connector an empty local directory and start it with a stable event source. The example uses `upper` to exercise delivery. A real handler should parse the [event envelope](#stable-event-identity-and-acknowledgement) and apply its effect idempotently.

```sh
mkdir -m 700 target/webhook-queue
target/was-connector -broker http -listen 127.0.0.1:8090 -target shm://a -function upper \
  -queue-dir "$PWD/target/webhook-queue" -queue-size 1024 -event-source shop
```

In another terminal, send the same request twice. The first response is HTTP 202 after the local SQLite transaction commits. The second is HTTP 200 with the same receipt and its current status.

```sh
base=http://127.0.0.1:8090
for n in 1 2; do
  curl -fsSi -H 'X-Message-ID: order-42' --data 'paid' "$base/publish/orders"
done
curl -fsS "$base/queue"
curl -fsS "$base/dlq"
```

**Publication.** Use `POST /publish` for the configured `-topic` (default `events`) or `POST /publish/{topic}`. A topic accepts 1–64 ASCII letters, digits, dots, underscores or hyphens, excluding `.` and `..`. The body limit is 64 KiB. Allow space for the encoded envelope in the guest input. A single optional `traceparent` header of up to 128 bytes travels with the event.

* Supply a unique `X-Message-ID` before the first attempt. Use 1–128 ASCII letters, digits or `._:-`. The connector generates an ID if omitted. A lost response can then leave the publisher without a key for safe retries.
* A new receipt looks like `{"receipt":"1","id":"order-42","topic":"orders","status":"queued","attempt":0}`. For an uncertain response, retry with the same topic, ID and exact bytes while the receipt is retained. A conflicting payload returns 409. Repeating a publish never redrives a retained dead letter.
* `-queue-size` (1–65,536, default 1,024) counts queued, in-flight and dead events. A full queue or 32 busy publisher slots returns 503 with `Was-Admission: rejected`. An unmarked storage failure can leave acceptance uncertain. The last 4,096 completed receipts retain a digest after acknowledgement or discard. Once evicted, a key can be accepted again. Keep effect keys for the full business replay window.

**Operation.** The connector resumes queued events after a restart. A call interrupted in flight may already have applied its effect. The connector moves it to the dead-letter queue with an unknown outcome and waits for an operator. A storage error during settlement stops dispatch. Check disk health before restarting.

| Operator request | Result |
| --- | --- |
| `GET /queue` | Queued, in-flight and dead counts, cumulative completions and capacity |
| `GET /events/{receipt}` | Retained status and attempt, or 404 |
| `GET /dlq?after=0` | Up to 16 dead letters in receipt order, including `payload_base64`, reason and optional `event_id`. Pass the last receipt as the next cursor. |
| `POST /dlq/{receipt}/{attempt}/redrive` | Requeue the original event with its original identity |
| `POST /dlq/{receipt}/{attempt}/discard` | Retire the event and release its slot |

Check the external effect first. Use the reviewed receipt and attempt from `/dlq`, for example `curl -fsS -X POST "$base/dlq/$receipt/$attempt/redrive"`. Both operations take an empty body and return 204. A stale decision returns 409. Read the current status before acting again.

**Access and storage.** The example leaves both roles open on loopback. For authenticated operation, use distinct bearer tokens in `WAS_BROKER_AUTH_TOKEN` for publication and `WAS_BROKER_ADMIN_TOKEN` for operator requests. [TLS and publisher authentication](getting-started.md#send-events) are mandatory outside loopback. `GET /health` is a liveness check without bearer authentication.

Use an absolute, private 0700 directory owned by the connector on persistent local storage outside the build tree. One connector holds an exclusive lock. Keep the target, function, ABI, event source and default topic unchanged across restarts. The database uses WAL and full synchronization. Protect the plaintext data, monitor free space and keep the directory separate from worker storage. The count limit does not cap filesystem usage. Loss of the host or disk requires separate recovery arrangements.

## Redis, RabbitMQ and Kafka

Use the disposable [Compose stack](../docker/brokers.yaml). Broker ports bind to loopback. Provision each dead-letter destination before consuming events.

```sh
export COMPOSE_FILE=docker/brokers.yaml COMPOSE_PROJECT_NAME=was-brokers
docker compose up -d --wait
```

**Redis Streams** creates its consumer group and uses `jobs:dlq` for failed events.

```sh
docker compose exec -T redis redis-cli XADD jobs '*' payload hello
target/was-connector -broker redis -broker-addr 127.0.0.1:6379 -topic jobs -function upper
```

**RabbitMQ** uses the example broker’s local guest credentials. A missing dead-letter queue leaves the source message available for redelivery.

```sh
for q in jobs jobs.dlq; do
  curl -fsS -u guest:guest -X PUT -H 'Content-Type: application/json' --data '{"durable":true,"arguments":{}}' "http://127.0.0.1:15672/api/queues/%2F/$q"
done
curl -fsS -u guest:guest -H 'Content-Type: application/json' --data '{"properties":{},"routing_key":"jobs","payload":"hello","payload_encoding":"string"}' http://127.0.0.1:15672/api/exchanges/%2F/amq.default/publish
target/was-connector -broker rabbitmq -broker-addr 127.0.0.1:5672 -topic jobs -function upper
```

**Kafka** uses Redpanda locally. By default, assign a single consumer to each group and partition. Offsets commit after successful delivery or confirmed dead-letter publication.

If offset lookup or polling returns a connection error, including EOF, the connector exits with an error identifying the failed operation. Check broker health and free space before restarting the consumer. It resumes from the committed offset. An exhausted stdin stream and an intentional shutdown still exit cleanly.

```sh
docker compose exec -T kafka rpk -X brokers=127.0.0.1:9092 topic create jobs jobs.dlq
printf 'hello\n' | docker compose exec -T kafka rpk -X brokers=127.0.0.1:9092 topic produce jobs
target/was-connector -broker kafka -broker-addr 127.0.0.1:9092 -topic jobs -partition 0 -function upper
```

For automatic assignment, give each replica the same group and event source.

```sh
target/was-connector -broker kafka -broker-addr 127.0.0.1:9092 -topic jobs \
  -kafka-group -group processors -event-source site1 -function handle
```

Use a bytes guest that understands the envelope below. Each member finishes one record before releasing its assignment. Use at most three retries to stay within the two-minute rebalance window. A lost session or uncertain commit can still cause redelivery. Deduplicate effects by event ID. Never mix manual and managed consumers in one group. New groups read retained records from the start.

## Stable event identity and acknowledgement

Redis Streams, Kafka, RabbitMQ and durable HTTP queues support `-event-source NAME` with `-abi bytes`. By default the function receives the original UTF-8 payload. With this flag it receives a UTF-8 JSON string containing `event_id` and `payload`. Upgrade the guest to parse this envelope before enabling the flag. The encoded envelope must fit the 64 KiB guest input limit. Invalid UTF-8 and oversized events go to the dead-letter destination with the original bytes.

```sh
target/was-connector -broker redis -broker-addr 127.0.0.1:6379 -topic jobs \
  -event-source billing-eu-1 -function handle_invoice -abi bytes
```

For example, Redis entry `1700000000000-0` on stream `jobs` with payload `invoice-27` reaches the guest as

```json
{"event_id":"v1:billing-eu-1:redis:am9icw:1700000000000-0","payload":"invoice-27"}
```

Choose a unique, stable source name for each broker installation and data lifetime. Use 1–64 letters, digits, dots, underscores or hyphens, excluding `.` and `..`. Keep this name across restarts, consumer changes and address changes. Change it when recreating a stream or topic that can reuse positions. Treat IDs as opaque and scope effects to the tenant and business operation. Two consumers sharing the same event and source get the same ID.

| Broker | Identity within the source | Dead-letter metadata |
| --- | --- | --- |
| Redis Streams | Stream name and entry ID | `event_id` field |
| Kafka | Topic, partition and offset | `was-event-id` header |
| RabbitMQ | Virtual host, queue and producer `message_id` | `was-event-id` header and original `message_id` |
| Durable HTTP | Topic and message ID, each encoded in unpadded base64url after `v1:<source>:http:` | `event_id` and original `id` |

RabbitMQ producers must supply a unique `message_id` and reuse it only for the same event. In envelope mode a missing ID causes dead-letter handling without guest execution. A delivery tag changes between sessions. Redis and Kafka re-publication at a new position creates a new ID, even for identical bytes. On manual redrive preserve the saved key at the effect boundary.

The connector retries only a failed dial or HTTP 404 or 503 with `Was-Admission: rejected`, with the same encoded body. A marked 404 can occur during a change in function availability. The connector acknowledges a delivery after a valid HTTP 200 invocation reply with status `ok`. An ambiguous reply, HTTP 504, other terminal error or exhausted retries goes to the dead-letter destination. The source delivery retires only after successful dead-letter publication. Failed settlement stops the dispatcher. On shutdown a dispatched call can still finish and settle within bounded timeouts.

**Make the effect idempotent.** A crash after execution and before acknowledgement can cause another invocation. A lost reply can also put an already-applied event in a dead-letter queue. Use a sink that commits its effect and a unique key together. For example, if storing a ledger entry is the entire effect, enforce a unique `(tenant, operation, event_id)` constraint on the ledger row. On duplicate, verify the original payload and return the committed result. If the effect is an external API call, that API needs its own idempotency contract. A local marker written separately leaves a crash window. Keep keys through the full replay and backup horizon.

The [crash test](../control/internal/connector/event_test.go) uses a SQLite sink fixture. It exits after the effect commits, redelivers under a new delivery tag and checks that one row exists. This demonstrates the sink contract. WAS cannot guarantee exactly-once execution for arbitrary guests or external systems.

## ZeroMQ and Zenoh

With the same Compose variables, start a separate worker and both consumers. The ZeroMQ publisher sends a message every second. The Zenoh adapter reads the router’s REST event stream. These are external event sources. The worker’s iceoryx2 transport handles local requests and replies.

```sh
docker compose up -d --build pull subscribe
curl -fsS -X PUT -H 'Content-Type: text/plain' --data hello http://127.0.0.1:8000/was/events
docker compose exec events-worker target/was -node shm://events logs upper
```

To target the native worker instead, start just `docker compose up -d zmq zenoh`. For native ZeroMQ install libzmq development headers and pkg-config, then run `make GOFLAGS=-tags=zmq cli`. The Docker image includes ZeroMQ.

```sh
target/was-connector -broker zmq -broker-addr 127.0.0.1:5555 -function upper
target/was-connector -broker zenoh -broker-addr 127.0.0.1:8000 -topic was/events -function upper
```

## BlazingMQ gateway

This experimental adapter requires a separate JSON gateway implementing the [frame contract](../control/internal/connector/bmq_broker.go). A native BlazingMQ endpoint cannot accept these frames. With a gateway on port 30114, run `target/was-connector -broker bmq -broker-addr 127.0.0.1:30114 -topic bmq://was/events -function upper`. The automated suite uses a protocol fixture. No gateway image ships with WAS.

## Cleanup

```sh
docker compose --profile events down -v
unset COMPOSE_FILE COMPOSE_PROJECT_NAME
```

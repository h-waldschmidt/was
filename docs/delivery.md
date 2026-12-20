# Broker delivery and recovery

Run `make test-delivery` with Docker. The test starts fresh loopback brokers and a native shared-memory worker. It checks every increment result and settlement. For a longer run use `python3 tests/broker_delivery.py --samples 1000` after building.

## Reading the report

The test sends one integer at a time through the production dispatcher. It warms each path with ten calls. Times use one process clock except for worker-reported intervals.

* `publish_ns` covers the producer call. Redis and Kafka wait for a response. AMQP writes without publisher confirms.
* `receive_ns` runs from the producer return to the connector receiving the message. This includes any remaining broker and client delay. Kafka can prefetch while the producer waits.
* `dispatch_ns` covers encoding and request preparation. `invoke_ns` covers transport through reading the reply. Within that interval, `worker_wait_ns` is worker elapsed time less `execution_ns`.
* `settle_ns` includes reply validation and the acknowledgement call. An AMQP acknowledgement does not wait for a broker confirmation.
* `total_ns` ends at settlement. Reconnect includes closing and reopening the connector after publishing. Replay starts when replacing an already closed consumer with an unsettled message. It excludes the first attempt and the Redis test claim delay.

## Local measurements

One WSL2 run with Docker Desktop, one native worker and 1,000 warm deliveries per broker. All times are microseconds. The final two columns use five trials each. These serial measurements include virtualization and have no competing publishers by design. They do not measure throughput or production tail latency.

| Broker | Worker wait p50 | Execution p50 | Total p50 | Total p99 | Reconnect p50 | Replay p50 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Redis Streams | 31 | 1 | 1,531 | 1,870 | 24,755 | 23,126 |
| RabbitMQ | 31 | 1 | 794 | 973 | 36,474 | 34,177 |
| Redpanda, manual partition | 31 | 1 | 1,528 | 1,780 | 32,655 | 28,405 |

The first worker request after reconnect took 21–24 ms at the median. Keep the dispatcher and its IPC client alive across events. Broker protocol and acknowledgement differences make direct comparisons between rows unreliable.

## Recovery checks

A separate two-partition test aborts a Kafka transaction, commits another and closes the consumer after the SQLite effect commits but before acknowledgement. The next group member must see only committed input and the original event ID. The unique constraint suppresses the second write. Two members then share ownership, one leaves and the survivor must process both partitions.

The replay checks deliberately shorten the Redis claim interval to 1 ms. Use a production interval longer than the worst normal processing time. Preserve [stable IDs](connectors.md#stable-event-identity-and-acknowledgement) at the sink even with consumer groups.

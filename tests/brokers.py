"""Real broker tests using the same Compose services as the interactive examples."""
from contextlib import contextmanager
import base64
import json
import os
import socket
import subprocess
import urllib.request

from harness import Cluster, check, cli, stop, wait_for


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


@contextmanager
def brokers(cluster):
    env = dict(os.environ, REDIS_PORT="0", AMQP_PORT="0", AMQP_HTTP_PORT="0", KAFKA_PORT=port())

    def compose(*args, **kwargs):
        return subprocess.check_output(
            ["docker", "compose", "-p", cluster.prefix, "-f", "docker/brokers.yaml", *args],
            text=True, env=env, **kwargs).strip()

    try:
        compose("up", "-d", "--wait", "--wait-timeout", "90", timeout=240)
        yield compose
    finally:
        compose("down", "-v", timeout=60)


def connector(cluster, worker, broker, addr, topic, ready, trap=False, missing=False, events=False):
    function = "upper"
    if trap:
        function = "absent" if events else "spin"
    cmd = ["target/was-connector", "-broker", broker, "-broker-addr", addr, "-topic", topic,
           "-target", worker, "-function", function, "-abi", "i32" if function == "spin" else "bytes",
           "-retries", "0"]
    if events:
        cmd += ["-event-source", "suite"]
    log = cluster.path / f"{topic}.err"
    with log.open("w") as stderr, subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=stderr) as child:
        try:
            if missing:
                check(child.wait(15) != 0 and "unroutable AMQP" in log.read_text(), log.read_text())
                return

            def delivered():
                if child.poll() is not None:
                    stats = child.stdout.read().decode(errors="replace").strip()
                    raise RuntimeError(f"{broker} {topic} exited early ({child.returncode}), "
                                       f"stats {stats!r}, stderr {log.read_text()!r}")
                return ready()

            wait_for(delivered, 25, 0.2)
        finally:
            stop(child)
        check(child.returncode == 0, log.read_text())
        stats = json.load(child.stdout)
        check(stats["dlqed"] == int(trap) and stats["acked"] == (0 if trap else 2), stats)


def test(cluster, worker, compose):
    def address(service, port):
        result = compose("port", service, str(port))
        check(result.startswith("127.0.0.1:"), result)
        return result

    def count():
        return sum(t["function"] == "upper" and t["status"] == "ok" for t in cli(worker, "traces"))

    def redis(*args):
        return compose("exec", "-T", "redis", "redis-cli", *args)

    addr = address("redis", 6379)
    for payload in ("one", "two"):
        redis("XADD", "jobs", "*", "payload", payload)
    connector(cluster, worker, "redis", addr, "jobs", lambda: count() == 2, events=True)
    check(redis("XPENDING", "jobs", "was-group").splitlines()[0] == "0", "pending Redis delivery")
    redis("XADD", "trap", "*", "payload", "1")
    connector(cluster, worker, "redis", addr, "trap", lambda: redis("XLEN", "trap:dlq") == "1", trap=True)
    check(redis("XPENDING", "trap", "was-group").splitlines()[0] == "0", "unsettled Redis trap")
    event = redis("XADD", "events", "*", "payload", "example")
    connector(cluster, worker, "redis", addr, "events", lambda: redis("XLEN", "events:dlq") == "1",
              trap=True, events=True)
    letter = redis("XRANGE", "events:dlq", "-", "+").splitlines()
    check("v1:suite:redis:ZXZlbnRz:" + event in letter and "example" in letter, letter)
    print("Redis acknowledgement, dead letter and event identity passed", flush=True)

    addr = address("rabbitmq", 5672)
    api = "http://" + address("rabbitmq", 15672) + "/api/"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def rabbit(path, method="POST", **body):
        req = urllib.request.Request(api + path, json.dumps(body).encode(), method=method,
            headers={"Authorization": "Basic " + base64.b64encode(b"guest:guest").decode(),
                     "Content-Type": "application/json"})
        with opener.open(req, timeout=5) as response:
            return json.loads(response.read() or b"null")

    def get(queue):
        return rabbit("queues/%2F/" + queue + "/get", count=5, ackmode="ack_requeue_true", encoding="auto")

    for queue in ["jobs", "jobs.dlq", "trap", "trap.dlq", "missing"]:
        rabbit("queues/%2F/" + queue, "PUT", durable=True, auto_delete=False, arguments={})
    for queue, payload in [("jobs", "one"), ("jobs", "two"), ("trap", "1"), ("missing", "1")]:
        result = rabbit("exchanges/%2F/amq.default/publish",
                        properties={"message_id": "id-" + payload, "delivery_mode": 2}, routing_key=queue,
                        payload=payload, payload_encoding="string")
        check(result["routed"], queue)
    connector(cluster, worker, "rabbitmq", addr, "jobs", lambda: count() == 4)
    check(not get("jobs"), "unsettled RabbitMQ delivery")
    connector(cluster, worker, "rabbitmq", addr, "trap", lambda: len(get("trap.dlq")) == 1, trap=True)
    connector(cluster, worker, "rabbitmq", addr, "missing", None, trap=True, missing=True, events=True)
    check(wait_for(lambda: get("missing"))[0]["payload"] == "1", "original lost")
    # Restart the disposable broker while the durable original is unsettled.
    compose("restart", "rabbitmq", timeout=60)
    compose("up", "-d", "--no-recreate", "--wait", "--wait-timeout", "90", "rabbitmq", timeout=120)
    addr = address("rabbitmq", 5672)
    api = "http://" + address("rabbitmq", 15672) + "/api/"
    check(wait_for(lambda: get("missing"))[0]["payload"] == "1", "original lost on broker restart")
    rabbit("queues/%2F/missing.dlq", "PUT", durable=True, auto_delete=False, arguments={})
    connector(cluster, worker, "rabbitmq", addr, "missing", lambda: len(get("missing.dlq")) == 1,
              trap=True, events=True)
    letter = get("missing.dlq")[0]
    check(letter["properties"]["headers"]["was-event-id"] == "v1:suite:amqp:Lw:bWlzc2luZw:aWQtMQ", letter)
    check(letter["properties"]["message_id"] == "id-1" and letter["payload"] == "1", letter)
    print("RabbitMQ acknowledgement, missing queue, broker restart, redelivery and dead-letter identity passed", flush=True)

    addr = address("kafka", 19092)

    def rpk(*args, **opts):
        return compose("exec", "-T", "kafka", "rpk", "-X", "brokers=127.0.0.1:9092", *args, **opts)

    rpk("topic", "create", "jobs", "jobs.dlq", "trap", "trap.dlq", "events", "events.dlq")
    for batch in (1, 2):
        if batch == 2:
            # Keep the data volume and verify a fresh connector resumes
            # from the committed position after the broker itself restarts.
            compose("restart", "kafka", timeout=60)
            compose("up", "-d", "--no-recreate", "--wait", "--wait-timeout", "90", "kafka", timeout=120)
            addr = address("kafka", 19092)
        rpk("topic", "produce", "jobs", input="one\ntwo\n")
        connector(cluster, worker, "kafka", addr, "jobs", lambda: count() == 4 + 2 * batch)
        offsets = rpk("group", "describe", "was-group")
        check(any(line.split()[:3] == ["jobs", "0", str(2 * batch)] for line in offsets.splitlines()), offsets)
    rpk("topic", "produce", "trap", input="1\n")

    def dead_letter():
        try:
            return rpk("topic", "consume", "trap.dlq", "-n", "1", "--offset", "start",
                       "-f", "%v", timeout=4) == "1"
        except subprocess.TimeoutExpired:
            return False

    connector(cluster, worker, "kafka", addr, "trap", dead_letter, trap=True)
    rpk("topic", "produce", "events", input="example\n")

    def event_dead_letter():
        try:
            letter = rpk("topic", "consume", "events.dlq", "-n", "1", "--offset", "start",
                         "-f", "%v\\n%h{%k=%v\\n}", timeout=4).splitlines()
            check("example" in letter and "was-event-id=v1:suite:kafka:ZXZlbnRz:0:0" in letter, letter)
            return True
        except subprocess.TimeoutExpired:
            return False

    connector(cluster, worker, "kafka", addr, "events", event_dead_letter, trap=True, events=True)
    print("Kafka restart, offset commit, dead letter and event identity passed")


if __name__ == "__main__":
    with Cluster() as cluster, brokers(cluster) as compose:
        test(cluster, cluster.worker("broker"), compose)

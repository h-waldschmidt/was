"""Use isolated brokers and a real worker for delivery and recovery checks."""
import argparse
import json
import math
import os
import subprocess

from brokers import brokers
from harness import Cluster, check


def run(cluster, compose, samples):
    def address(service, port):
        addr = compose("port", service, str(port))
        check(addr.startswith("127.0.0.1:"), addr)
        return addr

    compose("exec", "-T", "kafka", "rpk", "-X", "brokers=127.0.0.1:9092",
            "topic", "create", "recovery", "-p", "2")
    compose("exec", "-T", "kafka", "rpk", "-X", "brokers=127.0.0.1:9092",
            "topic", "create", "timing", "-p", "1")
    env = dict(os.environ, WAS_TEST_KAFKA=address("kafka", 19092),
               WAS_TEST_REDIS=address("redis", 6379), WAS_TEST_AMQP=address("rabbitmq", 5672),
               WAS_TEST_WORKER=cluster.worker("delivery"), WAS_TEST_SAMPLES=str(samples))
    result = subprocess.run(["go", "test", "-v", "-count=1", "-timeout=5m",
                             "-run", "^TestReal(KafkaRecovery|Delivery)$", "./internal/connector"],
                            cwd="control", env=env, stdout=subprocess.PIPE, text=True, timeout=340)
    lines = result.stdout.splitlines()
    if result.returncode:
        raise RuntimeError("\n".join(line for line in lines if not line.startswith("DELIVERY "))[-4000:])
    rows = [json.loads(line[9:]) for line in lines if line.startswith("DELIVERY ")]
    for broker in ("REDIS", "AMQP", "KAFKA"):
        for phase in ("steady", "reconnect", "replay"):
            group = [r for r in rows if r["broker"] == broker and r["phase"] == phase]
            check(len(group) == (samples if phase == "steady" else 5), (broker, phase, len(group)))
            report = dict(broker=broker, phase=phase, samples=len(group))
            for key in group[0]:
                if key.endswith("_ns"):
                    values = sorted(r[key] for r in group)
                    check(values[0] >= 0, (broker, phase, key))
                    report[key] = dict(p50=values[(len(values)-1)//2], max=values[-1])
                    if len(values) >= 100:
                        report[key]["p99"] = values[math.ceil(0.99*len(values))-1]
            print(json.dumps(report))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=200)
    args = parser.parse_args()
    if not 1 <= args.samples <= 10000:
        parser.error("expected 1..10000 samples")
    with Cluster() as cluster, brokers(cluster) as compose:
        run(cluster, compose, args.samples)

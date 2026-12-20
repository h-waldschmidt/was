"""Use isolated brokers and a real worker for delivery and recovery checks."""
import os
import subprocess

from brokers import brokers
from harness import Cluster, check


def run(cluster, compose):
    def address(service, port):
        addr = compose("port", service, str(port))
        check(addr.startswith("127.0.0.1:"), addr)
        return addr

    compose("exec", "-T", "kafka", "rpk", "-X", "brokers=127.0.0.1:9092",
            "topic", "create", "recovery", "-p", "2")
    env = dict(os.environ, WAS_TEST_KAFKA=address("kafka", 19092))
    subprocess.run(["go", "test", "-v", "-count=1", "-timeout=3m",
                    "-run", "^TestRealKafkaRecovery$", "./internal/connector"],
                   cwd="control", env=env, check=True, timeout=220)


if __name__ == "__main__":
    with Cluster() as cluster, brokers(cluster) as compose:
        run(cluster, compose)

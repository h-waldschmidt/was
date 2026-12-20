"""Kill and restart a durable webhook connector while one guest call is outstanding."""
import base64
from contextlib import contextmanager
import http.client
import json
import os
import signal
import subprocess

from harness import Cluster, check, cli, stop, wait_for


@contextmanager
def connector(directory, target):
    log = directory.parent / "connector.log"
    command = ["target/was-connector", "-broker", "http", "-listen", "127.0.0.1:0",
               "-queue-dir", str(directory), "-queue-size", "2", "-event-source", "shop",
               "-target", target, "-function", "upper", "-retries", "0"]
    with log.open("w") as stream:
        process = subprocess.Popen(command, stderr=stream, stdout=subprocess.PIPE, text=True)
    try:
        def listening():
            if process.poll() is not None:
                raise RuntimeError(log.read_text())
            return next((int(line.rsplit(":", 1)[1]) for line in log.read_text().splitlines()
                         if line.startswith("http broker listening on ")), None)

        port = wait_for(listening)

        def request(path, body=None, key=None, expected=200, trace=None):
            headers = {}
            if key:
                headers["X-Message-ID"] = key
            if trace:
                headers["Traceparent"] = f"00-{trace}-00f067aa0ba902b7-01"
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                client.request("GET" if body is None else "POST", path, body=body, headers=headers)
                reply = client.getresponse()
                data = reply.read()
                check(reply.status == expected, (path, reply.status, data[:256], log.read_text()))
                if reply.status == 503:
                    check(reply.getheader("Was-Admission") == "rejected", "missing pressure signal")
                return json.loads(data) if data and reply.status < 300 else None
            finally:
                client.close()

        yield process, request
    finally:
        stop(process)
        process.stdout.close()
        check(process.returncode in (0, -signal.SIGKILL), log.read_text())


def test_restart():
    with Cluster() as c:
        directory = (c.path / "inbox").resolve()
        directory.mkdir(mode=0o700)
        target = c.worker("events")
        worker = c.processes[target]
        trace = "4bf92f3577b34da6a3ce929d0e0e4736"
        with connector(directory, target) as (broker, request):
            request("/publish", b"warmup", "warm", 202)
            wait_for(lambda: request("/queue")["completed"] == 1)
            # Pause only this test worker after the connector has attached.
            worker.send_signal(signal.SIGSTOP)
            try:
                os.waitpid(worker.pid, os.WUNTRACED)
                pending = request("/publish", b"pending", "first", 202)
                wait_for(lambda: request("/queue")["in_flight"] == 1)
                queued = request("/publish", b"waiting", "second", 202, trace)
                request("/publish", b"more", "third", 503)
                broker.kill()
                check(broker.wait(timeout=5) == -signal.SIGKILL, "expected forced exit")
            finally:
                worker.send_signal(signal.SIGCONT)

        with connector(directory, target) as (_, request):
            wait_for(lambda: request("/events/" + queued["receipt"])["status"] == "acked")
            check(sum(t.get("trace_id") == trace for t in cli(target, "traces")) == 1, "queued trace missing")
            duplicate = request("/publish", b"waiting", "second")
            check(duplicate["receipt"] == queued["receipt"] and duplicate["status"] == "acked", duplicate)
            request("/publish", b"changed", "second", 409)
            dead = request("/dlq")
            check(len(dead) == 1 and dead[0]["receipt"] == pending["receipt"] and
                  "unknown" in dead[0]["reason"] and dead[0]["attempt"] == 1, dead)
            check(base64.b64decode(dead[0]["payload_base64"]) == b"pending" and
                  dead[0]["event_id"].startswith("v1:shop:http:"), dead)
            # This test guest has no external effect. Retry the uncertain delivery explicitly.
            path = "/dlq/" + pending["receipt"] + "/1/redrive"
            request(path, b"", expected=204)
            request(path, b"", expected=409)
            wait_for(lambda: request("/events/" + pending["receipt"])["status"] == "acked")
            invalid = request("/publish", b"\xff", "invalid", 202)
            wait_for(lambda: request("/queue")["dead"] == 1)

        with connector(directory, target) as (_, request):
            dead = request("/dlq")
            check(len(dead) == 1 and base64.b64decode(dead[0]["payload_base64"]) == b"\xff", dead)
            request("/dlq/" + invalid["receipt"] + "/1/discard", b"", expected=204)
            check(request("/queue") == dict(queued=0, in_flight=0, dead=0, capacity=2, completed=4),
                  "wrong final queue counts")
            check(sum(t.get("trace_id") == trace for t in cli(target, "traces")) == 1, "duplicate invocation")
    print("Durable webhook crash recovery, deduplication, dead letters and guarded redrive passed")


if __name__ == "__main__":
    test_restart()

"""Compile generated TinyGo projects and check both worker ABIs."""
from pathlib import Path
import subprocess

from harness import Cluster, check, cli, raw


with Cluster() as cluster:
    worker = cluster.worker("tiny")
    binary = Path("target/was").resolve()
    for abi in ("i32", "bytes"):
        name = "tiny-" + abi
        subprocess.run([binary, "-lang", "tinygo", "-abi", abi, "init", name],
                       cwd=cluster.path, check=True, timeout=15)
        project = cluster.path / name
        subprocess.run(["make", "-C", project, "deploy", f"WAS={binary} -node {worker} -create-only"],
                       check=True, timeout=180)
        deployed = cli(worker, "describe", name)
        check(deployed["abi"] == abi, deployed)
    for endpoint in (worker, cluster.router(worker)):
        check(cli(endpoint, "invoke", "tiny-i32", 41)["output"] == 42, "integer result")
        for payload in (b"", b"Hi\x00was", bytes(range(256)) * 256):
            check(raw(endpoint, "tiny-bytes", payload) == payload.upper(), "byte result")
    print("TinyGo integer and byte templates passed direct and proxied execution")

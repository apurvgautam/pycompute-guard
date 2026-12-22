"""Exercise the offline review bundle and enrollment helpers together."""

import base64
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import pytest


FIXTURE = Path(__file__).resolve().parents[1] / "examples/shared_kubernetes"


def run(*args: str, cwd: Path, input: bytes | None = None) -> bytes:
    return subprocess.run(
        args, cwd=cwd, input=input, check=True, capture_output=True, timeout=30,
    ).stdout


@pytest.mark.skipif(
    os.name != "posix" or getattr(os, "geteuid", lambda: 0)() == 0 or shutil.which("openssl") is None,
    reason="offline enrollment requires a non-root POSIX environment and OpenSSL",
)
def test_review_service_identity_matches_offline_enrollment() -> None:
    # Enrollment requires protected ancestors; the default OS temp root can
    # be world-writable on Linux even if our immediate scratch is private.
    with tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-kube-integration-") as temporary:
        check_review_service_identity(Path(temporary).resolve())


def check_review_service_identity(scratch: Path) -> None:
    review = json.loads(run(
        sys.executable, "-I", str(FIXTURE / "render.py"),
        "--coordinator-ip", "10.96.0.23", cwd=scratch,
    ))
    service, = [
        resource for resource in review["foundation"]
        if resource["kind"] == "Service" and resource["metadata"]["name"] == "coordinator"
    ]
    service_ip = service["spec"]["clusterIP"]
    assert service_ip == "10.96.0.23"
    assert review["signing"]["subject_alt_name"] == f"IP:{service_ip}"

    enrollment = scratch / "enrollment"
    run(
        sys.executable, "-I", str(FIXTURE / "provision.py"), str(enrollment),
        "--cluster-ip", service_ip, cwd=scratch,
    )

    for role in ("app-a", "app-b", "coordinator"):
        receiver = review["receiver_exec"][f"{role}-1"]["command"]
        assert receiver == ["python", "/fixture/workload.py", "receive", role]
        packet = (enrollment / f"{role}.json").read_bytes()
        stage = scratch / f"stage-{role}"
        stage.mkdir(mode=0o700)
        run(
            sys.executable, "-I", str(FIXTURE / "workload.py"), *receiver[2:],
            "--offline-stage", str(stage), cwd=scratch, input=packet,
        )
        material = stage / "material"
        expected = {
            name: base64.b64decode(data, validate=True)
            for name, data in json.loads(packet)["files"].items()
        }
        if {path.name: path.read_bytes() for path in material.iterdir()} != expected:
            pytest.fail("received files differ from the expected role packet")
        if role == "coordinator":
            config = json.loads(expected["config.json"])
            assert all(config["transport"][key] == value
                       for key, value in review["signing"]["authorities"].items())
            details = run(
                "openssl", "x509", "-in", str(material / "server.pem"),
                "-noout", "-text", cwd=scratch,
            ).decode("ascii").splitlines()
            san, = [
                details[index + 1].strip() for index, line in enumerate(details)
                if line.strip() == "X509v3 Subject Alternative Name:"
            ]
            assert san == f"IP Address:{service_ip}"
        else:
            config = json.loads(expected["shared.json"])
            assert all(config[key] == value for key, value in review["signing"]["origins"].items())

"""Verify coordinator doctor through installed entrypoints and an enrolled service."""
import json
from pathlib import Path
import site
import subprocess
import sys
import sysconfig

import pytest
from test_shared_guard_service import pytestmark, service

from pycompute_guard._coordinator_protocol import Operation


@pytest.mark.parametrize("entry", ["module", "console"])
def test_doctor_respects_enrolled_scope_and_filters_identifiers(service, entry):
    fixture, process, stop, receiver = service
    fixture._register("slot-a")
    assert fixture._lane("slot-a", Operation.ACQUIRE, wait_ms=0)["state"] == "GRANTED"

    if entry == "module":
        executable = [sys.executable, "-m", "pycompute_guard"]
    else:
        script = Path(sysconfig.get_path("scripts")) / "pycompute-guard"
        if not script.is_file() and site.ENABLE_USER_SITE:
            user_scheme = sysconfig.get_preferred_scheme("user")
            script = Path(sysconfig.get_path("scripts", scheme=user_scheme)) / "pycompute-guard"
        executable = [str(script)]
    for principal, target, scope, charged in (
        ("admin", None, "aggregate", 1),
        ("admin", "slot-a", "slot", 1),
        ("slot-b", None, "slot", 0),
        ("slot-b", "slot-b", "slot", 0),
        ("slot-b", "slot-a", None, None),
    ):
        credential = fixture.directory / principal
        options = [] if target is None else ["--slot-id", target]
        invocation = subprocess.run([
            *executable, "coordinator", "doctor", "--json", "--observe-url",
            fixture.urls["observe_url"], "--domain-id", fixture.config.domain_id,
            "--ca-file", str(fixture.ca), "--credential-file", str(credential), *options,
        ], capture_output=True, text=True, timeout=10)
        assert not invocation.stderr and len(invocation.stdout.splitlines()) == 1
        success = scope is not None
        assert invocation.returncode == (0 if success else 1)
        assert json.loads(invocation.stdout) == {
            "schema_version": 1, "command": "coordinator_doctor",
            "status": "ok" if success else "error",
            "error": None if success else {"code": "DENIED"},
            "result": {"context": scope, "readiness": "READY", "recovery_hint": "NONE",
                       "counts": {"charged": charged, "queued": 0, "uncertain": 0},
                       "recommendations": []} if success else None,
        }
        for sentinel in (fixture.config.domain_id, "slot-a", "slot-b", "project-a", "project-b",
                         fixture.urls["observe_url"], str(fixture.ca), str(credential),
                         credential.read_text(encoding="ascii").strip()):
            assert sentinel not in invocation.stdout
    stop.set()
    fixture._report(process, receiver, "stopped")

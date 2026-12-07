"""Opt-in host-only Docker resource certification runner (stdlib only)."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
import re
import signal
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
LABEL = "org.pycompute-guard.resource-certification"
CASES = (
    ("fractional", 150000, 512 * 1024**2),
    ("sub_one", 50000, 384 * 1024**2),
    ("no_quota", None, 640 * 1024**2),
)
TIMEOUT = 90


def command(args: list[str], timeout: int = 15) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)


def get_output(args: list[str]) -> str:
    proc = command(args)
    if proc.returncode:
        raise RuntimeError(f"command returned {proc.returncode}")
    return proc.stdout.strip()


def digest(paths: list[Path]) -> str:
    h = hashlib.sha256()
    for path in sorted(paths):
        h.update(str(path.relative_to(ROOT)).encode())
        h.update(b"\0")
        h.update(hashlib.sha256(path.read_bytes()).digest())
    return h.hexdigest()


def case(image: str, name: str, quota: int | None, memory: int, args: argparse.Namespace) -> dict:
    container = f"pcg-resource-cert-{name}-{uuid.uuid4().hex[:12]}"
    result = {"name": name, "requested": {"cpuset": args.cpuset, "quota_us": quota,
              "period_us": 100000, "memory_bytes": memory}, "verdict": "blocked"}
    create = ["docker", "create", "--name", container, "--label", f"{LABEL}=true",
              "--pull", "never", "--network", "none", "--cap-drop", "ALL",
              "--security-opt", "no-new-privileges", "--user", "65534:65534",
              "--pids-limit", "64", "--memory", str(memory), "--memory-swap", str(memory),
              "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,size=32m",
              "--shm-size", "16m", "--cpuset-cpus", args.cpuset,
              "--cpu-period", "100000",
              "--mount", f"type=bind,src={ROOT / 'src'},dst=/candidate-src,readonly",
              "--mount", f"type=bind,src={HERE / 'probe.py'},dst=/probe.py,readonly",
              "--env", "PYTHONPATH=/candidate-src", "--env", "PYTHONDONTWRITEBYTECODE=1"]
    if quota is not None:
        create += ["--cpu-quota", str(quota)]
    create += [image, "python", "/probe.py", "--cpuset", args.cpuset,
               "--memory", str(memory), "--controller-version", args.controller_version]
    if quota is not None:
        create += ["--quota", str(quota)]
    created = False
    try:
        response = command(create, timeout=TIMEOUT)
        result["create_exit_code"] = response.returncode
        if response.returncode:
            result["reason"] = "docker_create_rejected"
            return result
        created = True
        # Strictly selected fields; do not serialize host paths, credentials or
        # unrelated Docker inspect metadata. Runtime config is not kernel proof.
        fmt = ('{"privileged":{{json .HostConfig.Privileged}},'
               '"cap_drop":{{json .HostConfig.CapDrop}},'
               '"network_mode":{{json .HostConfig.NetworkMode}},'
               '"runtime":{{json .HostConfig.Runtime}},'
               '"read_only":{{json .HostConfig.ReadonlyRootfs}},'
               '"user":{{json .Config.User}},'
               '"mount_destinations":[{{range $i,$m := .Mounts}}{{if $i}},{{end}}{{json $m.Destination}}{{end}}]}')
        result["container_security_config"] = json.loads(get_output(["docker", "inspect", "--format", fmt, container]))
        cfg = result["container_security_config"]
        if not (cfg["privileged"] is False and cfg["cap_drop"] == ["ALL"]
                and cfg["network_mode"] == "none" and cfg["read_only"] is True
                and cfg["user"] == "65534:65534"
                and sorted(cfg["mount_destinations"]) == ["/candidate-src", "/probe.py"]):
            result.update(verdict="fail", reason="unexpected_security_configuration")
            return result
        response = command(["docker", "start", "--attach", container], timeout=TIMEOUT)
        result["exit_code"] = response.returncode
        try:
            probe = json.loads(response.stdout)
        except json.JSONDecodeError:
            result.update(verdict="fail", reason="invalid_probe_json")
            return result
        result["probe"] = probe
        verdict = probe.get("verdict")
        if verdict not in ("pass", "blocked", "fail") or response.returncode != {"pass": 0, "blocked": 2, "fail": 1}[verdict]:
            result.update(verdict="fail", reason="probe_exit_mismatch")
        else:
            result["verdict"] = verdict
        return result
    except subprocess.TimeoutExpired:
        result.update(verdict="fail" if created else "blocked", reason="hard_timeout")
        return result
    except (RuntimeError, OSError, ValueError, KeyError) as exc:
        result["reason"] = "docker_runner_error"
        result["exception_type"] = type(exc).__name__
        return result
    finally:
        # UUID names are private to this execution; additionally verify our
        # exact label before removal. Never operate on other containers.
        try:
            label = command(["docker", "inspect", "--format", '{{index .Config.Labels "' + LABEL + '"}}', container])
            if label.returncode == 0 and label.stdout.strip() == "true":
                removed = command(["docker", "rm", "--force", container])
                result["cleanup"] = removed.returncode == 0
            else:
                # An inspect failure alone does not prove absence (the daemon
                # might be unreachable). Confirm with a successful filtered ps.
                listed = command(["docker", "ps", "-a", "--filter", f"name=^/{container}$", "--format", "{{.Names}}"])
                result["cleanup"] = not created and listed.returncode == 0 and not listed.stdout.strip()
        except (OSError, subprocess.TimeoutExpired):
            result["cleanup"] = False
        if not result["cleanup"]:
            result.update(verdict="fail", reason="cleanup_unconfirmed")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--image", required=True, help="Locally installed, native-architecture Python 3.11–3.14 image (no pulls)")
    p.add_argument("--cpuset", required=True, help="Two distinct CPU IDs available to the Docker worker, e.g. 0,1")
    p.add_argument("--controller-version", required=True, choices=("v1", "v2"))
    p.add_argument("--output", type=Path, required=True, help="New evidence JSON path (never overwritten)")
    args = p.parse_args()
    if not re.fullmatch(r"\d{1,5},\d{1,5}", args.cpuset) or len(set(map(int,args.cpuset.split(",")))) != 2:
        p.error("cpuset must contain two distinct numeric CPU IDs")
    if args.output.exists():
        p.error("output already exists")
    args.output.parent.mkdir(parents=True, exist_ok=True)

    # Preserve a bounded evidence file even when a later case fails.
    evidence = {"schema_version": 1, "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
                "cases": [], "matrix_verdict": "blocked", "matrix_is_full_certification": False}
    try:
        evidence["source_revision"] = get_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"])
        evidence["source_tree_dirty"] = bool(get_output(["git", "-C", str(ROOT), "status", "--porcelain", "--", "src", "pyproject.toml"]))
        source_paths = list((ROOT / "src").rglob("*.py")) + [ROOT / "pyproject.toml"]
        harness_paths = [HERE / "run_docker.py", HERE / "probe.py"]
        evidence["source_sha256"] = digest(source_paths)
        evidence["harness_sha256"] = digest(harness_paths)
        info_fmt = ('{"architecture":{{json .Architecture}},"cgroup_driver":{{json .CgroupDriver}},'
                    '"cgroup_version":{{json .CgroupVersion}},"kernel":{{json .KernelVersion}},'
                    '"server_version":{{json .ServerVersion}},"operating_system":{{json .OperatingSystem}},'
                    '"runtime":{{json .DefaultRuntime}},"cpu_count":{{json .NCPU}},"memory_bytes":{{json .MemTotal}}}')
        info = json.loads(get_output(["docker", "info", "--format", info_fmt]))
        evidence["docker"] = info
        evidence["host"] = {"system": platform.system(), "architecture": platform.machine()}
        image_fmt = '{"id":{{json .Id}},"architecture":{{json .Architecture}},"os":{{json .Os}}}'
        image = json.loads(get_output(["docker", "image", "inspect", "--format", image_fmt, args.image]))
        evidence["image"] = image
        native = {"aarch64": "arm64", "x86_64": "amd64"}.get(info["architecture"], info["architecture"])
        if image["architecture"] != native or image["os"] != "linux":
            evidence["reason"] = "native_linux_image_required"
        elif str(info["cgroup_version"]) != args.controller_version[-1]:
            evidence["reason"] = "requested_controller_version_not_available"
        else:
            # Pin the local immutable image ID after inspection, not a mutable tag.
            for name, quota, memory in CASES:
                result = case(image["id"], name, quota, memory, args)
                evidence["cases"].append(result)
                print(f"{name}: {result['verdict']}", flush=True)
                if not result.get("cleanup"):
                    break  # Do not start new cases until our resources are removed.
            verdicts = [c["verdict"] for c in evidence["cases"]]
            if "fail" in verdicts:
                evidence["matrix_verdict"] = "fail"
            elif len(verdicts) == len(CASES) and all(v == "pass" for v in verdicts):
                evidence["matrix_verdict"] = "pass"  # Only this exact Docker case matrix.
            evidence["candidate_unchanged_during_run"] = (
                evidence["source_sha256"] == digest(list((ROOT / "src").rglob("*.py")) + [ROOT / "pyproject.toml"])
                and evidence["harness_sha256"] == digest(harness_paths))
            if not evidence["candidate_unchanged_during_run"]:
                evidence.update(matrix_verdict="fail", reason="candidate_changed")
    except KeyboardInterrupt:
        evidence["reason"] = "interrupted"
    except (RuntimeError, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as exc:
        evidence["reason"] = "preflight_error"
        evidence["exception_type"] = type(exc).__name__
    finally:
        with args.output.open("x", encoding="utf-8") as f:
            json.dump(evidence, f, indent=2, sort_keys=True, allow_nan=False)
            f.write("\n")
    print(f"Docker case matrix: {evidence['matrix_verdict']} (not full platform certification)")
    return {"pass": 0, "fail": 1, "blocked": 2}[evidence["matrix_verdict"]]


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())

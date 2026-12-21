"""Finite native/Compose example smoke; not reference, recovery or performance proof.

Run on standard hosted Linux runners as an ordinary user. Compose may also be
exercised on a local Linux VM (report that scope honestly). Only new synthetic
fixtures and uniquely named Docker resources are used. No recovery/reset occurs.
"""
from __future__ import annotations

import argparse
from ipaddress import IPv4Network, ip_network
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples/shared_compose"
BASE_IMAGE = "python:3.12-slim"


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def run(*args: str, timeout: int = 60, env: dict[str, str] | None = None,
        capture: bool = False, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                          text=True, timeout=timeout, check=check,
                          stdout=subprocess.PIPE if capture else None)


def architecture(machine: str) -> str:
    return {"amd64": "x86_64", "aarch64": "arm64"}.get(machine.lower(), machine.lower())


def environment(machine: str) -> None:
    require(os.geteuid() != 0, "Non-root receiving UID is required")
    require(architecture(platform.machine()) == architecture(machine), "Unexpected host architecture")
    print("FUNCTIONAL SMOKE ONLY: not the dedicated Linux >=8 CPU reference, "
          "performance, durability, recovery or containment certification.", flush=True)
    print(f"Host: {platform.platform()}; machine={platform.machine()}; "
          f"python={sys.version}; uid={os.geteuid()}; gid={os.getegid()}; "
          f"logical_cpus={os.cpu_count()}", flush=True)
    if hasattr(os, "sched_getaffinity"):
        print(f"CPU affinity: {sorted(os.sched_getaffinity(0))}", flush=True)
    for path in ("/sys/fs/cgroup/cpu.max", "/sys/fs/cgroup/cpuset.cpus.effective",
                 "/sys/fs/cgroup/memory.max"):
        if Path(path).is_file():
            print(f"{path}: {Path(path).read_text().strip()}", flush=True)
    if Path("/proc/meminfo").is_file():
        print(Path("/proc/meminfo").read_text().splitlines()[0], flush=True)


def native() -> None:
    require(sys.platform == "linux", "Native example requires Linux")
    import pycompute_guard

    require(not Path(pycompute_guard.__file__).resolve().is_relative_to(ROOT),
            "Native smoke must exercise the non-editably installed candidate")
    # Reuse the exact native example's independent process, loopback-listener,
    # protected-file, verified TLS, contention, slot authorization, and durable
    # close/reopen test. Explicitly reject skips (pytest otherwise exits zero).
    with tempfile.TemporaryDirectory(prefix="pcg-native-report-", dir=Path.home()) as report:
        xml = Path(report) / "native.xml"
        run(sys.executable, "-m", "pytest", "-rA", "-s",
            "tests/integration/test_shared_native_example.py", f"--junitxml={xml}", timeout=180)
        cases = ET.parse(xml).findall(".//testcase")
        require(len(cases) == 1 and not any(c.tag in {"skipped", "failure", "error"} for c in cases[0]),
                "Expected one actual passing native integration, not a skip")
    print("Native example actual integration PASS (noncertifying).", flush=True)


# Run the same authenticated public operator CLI wrapper inside the internal
# network, avoiding repeated container startup latency during the short jobs.
# No ports are published; no enrollment contents are printed.
OBSERVER = '''
import json, subprocess, time
from pathlib import Path
domain = json.loads(Path("/enrollment/observe.json").read_text())["domain_id"]
end = time.monotonic() + 45
while time.monotonic() < end:
    result = subprocess.run(["python", "/example/observe.py", "status"],
                            capture_output=True, text=True, timeout=10, check=True)
    fields = json.loads(result.stdout)["result"]
    assert fields["readiness"] == "READY" and fields["global_limit"] == 1
    assert fields["domain_id"] == domain and fields["scope"] == "aggregate"
    assert 0 <= fields["active"] <= 1 and 0 <= fields["queued"] <= 2
    assert fields["uncertain"] == 0
    print(json.dumps({k: fields[k] for k in ("global_limit", "active", "queued", "uncertain")}), flush=True)
    if (fields["active"], fields["queued"]) == (1, 1):
        break
    time.sleep(0.15)
else:
    raise SystemExit("No committed contention snapshot observed")
'''

SLOT_STATUS = '''
import json, os, sys
from pathlib import Path
config = json.loads(Path("/enrollment/observe.json").read_text())
os.execvp("pycompute-guard", ["pycompute-guard", "coordinator", "status",
    "--observe-url", config["observe_url"], "--domain-id", config["domain_id"],
    "--ca-file", "/enrollment/ca.pem", "--credential-file", "/enrollment/admin.token",
    "--slot-id", sys.argv[1], "--json"])
'''


class ComposeSmoke:
    def __init__(self, fixture_parent: Path, *, resource_limits: bool = False) -> None:
        self.project = f"pcg-smoke-{uuid.uuid4().hex}"
        self.image = f"pcg-example:{self.project}"
        self.root = fixture_parent / "enrollment"
        self.wheels = fixture_parent / "wheels"
        self.env = os.environ.copy()
        self.env.update(PCG_EXAMPLE_DIR=str(self.root), PCG_EXAMPLE_IMAGE=self.image,
                        PCG_EXAMPLE_UID=str(os.geteuid()), PCG_EXAMPLE_GID=str(os.getegid()),
                        COMPOSE_PROJECT_NAME=self.project)
        self.compose_started = False
        self.image_built = False
        self.numeric_address: str | None = None
        self.network_id: str | None = None
        self.resource_limits = resource_limits

    def command(self, *, bounded: bool) -> list[str]:
        command = ["docker", "compose", "--project-name", self.project, "-f", str(EXAMPLE / "compose.yaml")]
        if self.numeric_address is not None:
            command.extend(["-f", str(self.root / "network.json")])
        if bounded:
            command.extend(["-f", str(EXAMPLE / "compose.limits.yaml")])
        return command

    def compose(self, *args: str, **kwargs: object) -> subprocess.CompletedProcess[str]:
        command = self.command(bounded=self.resource_limits)
        return run(*command, *args, env=self.env, **kwargs)

    def provision_numeric(self) -> None:
        ids = run("docker", "network", "ls", "-q", capture=True).stdout.split()
        networks = json.loads(run("docker", "network", "inspect", *ids, capture=True).stdout) if ids else []
        used = [ip_network(item["Subnet"]) for net in networks for item in net["IPAM"]["Config"] or []
                if "Subnet" in item]
        if sys.platform == "linux" and shutil.which("ip"):
            routes = json.loads(run("ip", "-j", "route", "show", "table", "all", capture=True).stdout)
            used.extend(ip_network(row["dst"]) for row in routes if row.get("dst", "default") != "default")
        options = list(IPv4Network("172.30.240.0/24").subnets(new_prefix=28))
        offset = int(self.project[-2:], 16) % len(options)
        for subnet in options[offset:] + options[:offset]:
            if not any(subnet.overlaps(other) for other in used):
                run(sys.executable, str(EXAMPLE / "provision.py"), str(self.root), "--subnet", str(subnet))
                self.numeric_address = str(subnet.network_address + 2)
                return
        raise RuntimeError("No unused private subnet for the numeric Compose witness")

    def net(self) -> dict:
        name = f"{self.project}_budget"
        network = json.loads(run("docker", "network", "inspect", name, capture=True).stdout)[0]
        require(network["Internal"] and network["Driver"] == "bridge" and network["Scope"] == "local"
                and network["Labels"]["com.docker.compose.project"] == self.project,
                "Expected owned internal bridge")
        if self.network_id is None:
            self.network_id = network["Id"]
        require(network["Id"] == self.network_id, "Unexpected network replacement")
        return network

    def output(self, *args: str) -> str:
        return self.compose(*args, capture=True).stdout.strip()

    def container(self, service: str) -> str:
        container = self.output("ps", "-aq", service)
        require(len(container.splitlines()) == 1, f"Expected one {service} container")
        return container

    def inspect(self, container: str) -> dict:
        value = json.loads(run("docker", "inspect", container, capture=True).stdout)[0]
        require(value["Config"]["Labels"]["com.docker.compose.project"] == self.project,
                "Unexpected container project")
        return value

    def settings(self, container: str, service: str) -> None:
        value = self.inspect(container)
        config, host = value["Config"], value["HostConfig"]
        require(config["User"] == f"{os.geteuid()}:{os.getegid()}", "Incorrect receiving identity")
        require(host["ReadonlyRootfs"] and host["CapDrop"] == ["ALL"], "Incorrect runtime restrictions")
        require(not host["PortBindings"] and not host["Privileged"] and not host["PublishAllPorts"],
                "Unexpected privilege/public port exposure")
        require(any(option in {"no-new-privileges:true", "no-new-privileges=true"}
                    for option in host["SecurityOpt"]), "No-new-privileges missing")
        actual = {mount["Destination"]: (mount["Source"], mount["RW"], mount["Type"])
                  for mount in value["Mounts"]}
        expected = {"/enrollment": (str(self.root / service), False, "bind")}
        if service == "coordinator":
            expected["/ledger"] = (str(self.root / "state"), True, "bind")
        require(actual == expected, f"Unexpected {service} mounts")
        require(set(value["NetworkSettings"]["Networks"]) == {f"{self.project}_budget"},
                "Unexpected container network")
        if service == "coordinator" and self.numeric_address is not None:
            require(value["NetworkSettings"]["Networks"][f"{self.project}_budget"]["IPAddress"]
                    == self.numeric_address, "Coordinator did not retain the provisioned numeric address")
        print(f"{service} receiving UID/mounts/internal network/no published ports verified", flush=True)

    def state(self, container: str) -> dict:
        return self.inspect(container)["State"]

    def wait_exit(self, container: str, service: str) -> None:
        code = run("docker", "wait", container, capture=True, timeout=100).stdout.strip()
        state = self.state(container)
        require(code == "0" and state["ExitCode"] == 0 and not state["OOMKilled"]
                and not state["Running"], f"{service} did not exit normally")

    def status(self, *extra: str, check: bool = True) -> dict | None:
        result = self.compose("run", "--rm", "--no-deps", "-T", "operator", *extra,
                              timeout=30, capture=True, check=check)
        if result.returncode:
            return None
        envelope = json.loads(result.stdout)
        require(envelope["status"] == "ok", "Unexpected status response")
        return envelope["result"]

    def check_snapshot(self, fields: dict) -> None:
        domain = json.loads((self.root / "operator/observe.json").read_text())["domain_id"]
        require(fields["readiness"] == "READY" and fields["domain_id"] == domain
                and fields["global_limit"] == 1 and fields["scope"] == "aggregate",
                "Wrong coordinator identity, readiness or budget")
        require(0 <= fields["active"] <= 1 and 0 <= fields["queued"] <= 2
                and fields["uncertain"] == 0, "Unexpected shared accounting")

    def drained(self, *, startup: bool = False) -> None:
        end = time.monotonic() + 30
        while time.monotonic() < end:
            fields = self.status(check=not startup)
            if fields and fields["readiness"] == "READY":
                self.check_snapshot(fields)
                if (fields["active"], fields["queued"], fields["uncertain"]) == (0, 0, 0):
                    print("Committed READY G=1 active=0 queued=0 uncertain=0", flush=True)
                    return
            time.sleep(.3)
        raise RuntimeError("Expected drained READY status not observed")

    def closed_slots(self) -> None:
        for label in ("a", "b"):
            fields = self.status("python", "-c", SLOT_STATUS, f"slot-{label}")
            require(fields is not None and fields["slot_id"] == f"slot-{label}"
                    and fields["generation"] == 1 and fields["registration_status"] == "CLOSED"
                    and (fields["active"], fields["queued"], fields["uncertain"]) == (0, 0, 0),
                    "Expected closed slot with no charged work")

    def build(self, machine: str, wheelhouse: Path | None) -> dict:
        run("docker", "version")
        run("docker", "compose", "version")
        docker_machine, system, cpus, memory = run(
            "docker", "info", "--format", "{{.Architecture}} {{.OSType}} {{.NCPU}} {{.MemTotal}}",
            capture=True).stdout.split()
        require(system == "linux" and architecture(docker_machine) == architecture(machine),
                "Unexpected Docker engine OS/architecture")
        print(f"Docker engine: os={system}; machine={docker_machine}; "
              f"logical_cpus={cpus}; memory_bytes={memory}", flush=True)
        if wheelhouse is None:
            # Network access is only required for normal base/dependency acquisition.
            run("docker", "pull", BASE_IMAGE, timeout=240)
            self.wheels.mkdir(mode=0o700)
            run("docker", "run", "--rm", "--user", f"{os.geteuid()}:{os.getegid()}",
                "--mount", f"type=bind,src={self.wheels},dst=/wheelhouse", BASE_IMAGE,
                "python", "-m", "pip", "download", "--no-cache-dir", "--only-binary=:all:",
                "--dest", "/wheelhouse", "setuptools>=77", "wheel", "httpx>=0.28,<0.29",
                "h11>=0.16,<0.17", timeout=180)
        else:
            self.wheels = wheelhouse.resolve(strict=True)
        base = json.loads(run("docker", "image", "inspect", BASE_IMAGE, capture=True).stdout)[0]
        require(base["Os"] == "linux" and architecture(base["Architecture"]) == architecture(machine),
                "Unexpected base image OS/architecture")
        print(f"Base image ID: {base['Id']}; digests: {base['RepoDigests']}", flush=True)
        self.image_built = True
        run("docker", "build", "--pull=false", "--no-cache", "--network=none", "--build-context",
            f"wheelhouse={self.wheels}", "-f", str(EXAMPLE / "Dockerfile"), "-t", self.image,
            ".", timeout=240, env={**self.env, "DOCKER_BUILDKIT": "1"})
        image = json.loads(run("docker", "image", "inspect", self.image, capture=True).stdout)[0]
        require(image["Os"] == "linux" and architecture(image["Architecture"]) == architecture(machine),
                "Unexpected fixture image OS/architecture")
        print(f"Fixture image: {image['Id']}; architecture={image['Architecture']}", flush=True)
        freeze = run("docker", "run", "--rm", "--network", "none", self.image, "python", "-m",
                     "pip", "--disable-pip-version-check", "freeze", capture=self.resource_limits).stdout
        if freeze is not None:
            print(freeze, end="", flush=True)
        return {"base_id": base["Id"], "base_digests": base["RepoDigests"],
                "fixture_id": image["Id"], "architecture": image["Architecture"],
                "installed": freeze.splitlines() if freeze is not None else None}

    def exercise(self) -> None:
        self.provision_numeric()
        self.compose("config", "--quiet")
        require(not list((self.root / "state").iterdir()), "New fixture ledger is not empty")
        self.compose_started = True
        # Actual receiving-side checks are performed by the example entrypoint,
        # including the bootstrap profile (which has network_mode: none).
        self.compose("run", "--rm", "--no-deps", "-T", "bootstrap", "python", "-c",
                     'import os; from pathlib import Path; assert os.geteuid() != 0; '
                     'assert not list(Path("/ledger").iterdir())')
        bootstrap = self.output("run", "-d", "--no-deps", "--name",
                                f"{self.project}-bootstrap", "bootstrap")
        require(self.inspect(bootstrap)["HostConfig"]["NetworkMode"] == "none",
                "Bootstrap must be disconnected from the network")
        self.wait_exit(bootstrap, "offline bootstrap")
        run("docker", "logs", bootstrap)
        run("docker", "rm", bootstrap)
        self.compose("up", "-d", "--no-deps", "coordinator")
        coordinator = self.container("coordinator")
        self.drained(startup=True)
        self.net()
        self.settings(coordinator, "coordinator")

        observer = self.output("run", "-d", "--no-deps", "--name", f"{self.project}-observer",
                               "operator", "python", "-u", "-c", OBSERVER)
        self.settings(observer, "operator")
        # Wait for the observer's first valid sample *before* launching the apps.
        end = time.monotonic() + 20
        while time.monotonic() < end:
            logs = run("docker", "logs", observer, capture=True).stdout.splitlines()
            if logs:
                require(json.loads(logs[0]) == dict(global_limit=1, active=0, queued=0, uncertain=0),
                        "Observer did not first witness an empty domain")
                break
            require(self.state(observer)["Running"], "Observer exited before sampling")
            time.sleep(.15)
        else:
            raise RuntimeError("Observer did not start before app launch")

        self.compose("up", "-d", "--no-deps", "app-a", "app-b")
        for service in ("app-a", "app-b"):
            container = self.container(service)
            self.settings(container, service)
            self.wait_exit(container, service)
            log = run("docker", "logs", container, capture=True).stdout.strip()
            result = json.loads(log)
            require(result["project"] == f"project-{service[-1]}" and len(result["results"]) == 2
                    and all(item["worker_pid"] != result["parent_pid"]
                            and isinstance(item["checksum"], int) for item in result["results"]),
                    "Missing expected independent worker results")
            print(f"{service} exited normally with two worker results: {log}", flush=True)
        self.wait_exit(observer, "operator observer")
        samples = [json.loads(line) for line in run("docker", "logs", observer,
                                                    capture=True).stdout.splitlines()]
        require(any((sample["active"], sample["queued"]) == (1, 1) for sample in samples),
                "No committed G=1 active=1 queued=1 observation")
        print(f"Committed contention samples: {samples}", flush=True)
        self.drained()
        self.closed_slots()

        self.compose("stop", "coordinator", timeout=50)
        self.wait_exit(coordinator, "coordinator first stop")
        self.compose("up", "-d", "--no-deps", "coordinator")
        coordinator = self.container("coordinator")
        self.drained(startup=True)
        self.closed_slots()
        self.compose("stop", "coordinator", timeout=50)
        self.wait_exit(coordinator, "coordinator reopened stop")
        print("Compose functional smoke PASS: real TLS, shared contention, normal drain and durable reopen.",
              flush=True)

    def cleanup(self) -> None:
        # No global prune, external resource deletion, grant recovery or state
        # reset. A failed fixture directory is retained for local investigation.
        if self.compose_started:
            self.compose("down", "--remove-orphans", timeout=100)
        if self.image_built:
            probe = run("docker", "image", "inspect", self.image, check=False, capture=True)
            if probe.returncode == 0:
                run("docker", "image", "rm", self.image)


def compose(machine: str, wheelhouse: Path | None) -> None:
    parent = Path(tempfile.mkdtemp(prefix=".pcg-smoke-", dir=Path.home())).resolve()
    smoke = ComposeSmoke(parent)
    success = False
    try:
        smoke.build(machine, wheelhouse)
        smoke.exercise()
        success = True
    finally:
        try:
            smoke.cleanup()
        except BaseException:
            success = False
            raise
        finally:
            if success:
                # This exact disposable path was generated here, only after
                # all fixture processes drained, stopped and were removed.
                shutil.rmtree(parent)
            else:
                print(f"Failed synthetic fixture retained at {parent}; no recovery/reset performed. "
                      "Do not expose its enrollment files.", flush=True)


def compose_limits(machine: str, wheelhouse: Path, report: Path) -> None:
    if not __package__:
        sys.path.insert(0, str(ROOT))
    from examples.shared_compose.read_limits import engine
    from scripts.shared_compose_reopen import exercise
    from scripts.shared_dns_guard_deployment import compose_preflight
    from scripts.shared_dns_hybrid import cleanup_on_signal

    compose_preflight()
    runtime = engine()
    print(f"Bounded Compose runtime: {json.dumps(runtime)}", flush=True)
    with report.open("x") as evidence:
        parent = Path(tempfile.mkdtemp(prefix=".pcg-compose-limits-", dir=Path.home())).resolve()
        smoke = ComposeSmoke(parent, resource_limits=True)
        with cleanup_on_signal(smoke, parent):
            image = smoke.build(machine, wheelhouse)
            result = exercise(smoke, parent, runtime=runtime)
        require(not parent.exists(), "Bounded fixture files remained after teardown")
        require(not run("docker", "ps", "-aq", "--filter",
                        f"label=com.docker.compose.project={smoke.project}", capture=True).stdout.strip(),
                "Bounded project containers remained after teardown")
        require(not run("docker", "network", "ls", "-q", "--filter",
                        f"label=com.docker.compose.project={smoke.project}", capture=True).stdout.strip(),
                "Bounded project network remained after teardown")
        require(not run("docker", "image", "ls", "-q", "--filter",
                        f"reference={smoke.image}", capture=True).stdout.strip(),
                "Bounded project image tag remained after teardown")
        json.dump({**result, "image": image, "fixture_cleanup": True}, evidence, indent=2)
        evidence.write("\n")
    print(f"Bounded Compose functional witness PASS ({runtime['scope']}).", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("native", "compose"))
    parser.add_argument("--machine", required=True, choices=("x86_64", "arm64"))
    parser.add_argument("--wheelhouse", type=Path,
                        help="Compose only: already-approved compatible wheelhouse; no network acquisition")
    parser.add_argument("--resource-limits", action="store_true",
                        help="Compose only: run the explicit bounded function and live readback witness")
    parser.add_argument("--report", type=Path, help="Resource limits only: new private evidence file")
    args = parser.parse_args()
    os.umask(0o077)
    environment(args.machine)
    if args.resource_limits:
        require(args.mode == "compose" and args.wheelhouse is not None and args.report is not None,
                "The resource limits witness requires Compose, a wheelhouse and a new report file")
        compose_limits(args.machine, args.wheelhouse, args.report)
        return
    require(args.report is None, "A report applies only to the opt-in resource limits witness")
    if args.mode == "native":
        require(args.wheelhouse is None, "Wheelhouse only applies to Compose")
        native()
    else:
        compose(args.machine, args.wheelhouse)


if __name__ == "__main__":
    main()

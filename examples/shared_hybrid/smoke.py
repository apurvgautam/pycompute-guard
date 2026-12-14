"""Finite native Linux / Docker bridge smoke. No network or state reuse."""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import time

if __package__:
    from .provision import bridge_values, check_directory, provision, require_native_linux
else:
    from provision import bridge_values, check_directory, provision, require_native_linux


APP = Path(__file__).parent.parent / "shared_native" / "app.py"
CLI = [sys.executable, "-m", "pycompute_guard", "coordinator"]
DOCKER = ["docker", "--host", "unix:///var/run/docker.sock"]
DOCKER_ENV = {key: value for key, value in os.environ.items()
              if key not in {"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH"}}
LABEL = "pcg.synthetic.hybrid"
ID = re.compile(r"[0-9a-f]{64}")


def capture(args: list[str], *, docker: bool = False, timeout: float = 10) -> str:
    result = subprocess.run(args, check=True, timeout=timeout, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            env=DOCKER_ENV if docker else None)
    return result.stdout


def docker(*args: str, timeout: float = 10) -> str:
    return capture([*DOCKER, *args], docker=True, timeout=timeout)


def object_id(value: str) -> str:
    value = value.strip()
    if not ID.fullmatch(value):
        raise RuntimeError("Unexpected Docker object ID")
    return value


def inspect(kind: str, identity: str) -> dict:
    values = json.loads(docker(kind, "inspect", identity))
    if len(values) != 1:
        raise RuntimeError("Unexpected Docker object count")
    return values[0]


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def preflight(subnet: str) -> None:
    require_native_linux()
    require(os.geteuid() != 0,
            "Require non-root native Linux (not Docker Desktop)")
    info = json.loads(docker("info", "--format", "{{json .}}"))
    require(info["OSType"] == "linux" and info["KernelVersion"] == os.uname().release
            and "desktop" not in info.get("OperatingSystem", "").lower()
            and not any("rootless" in option or "userns" in option
                        for option in info.get("SecurityOptions", []) or []),
            "Require local rootful native Linux Docker with no UID remapping")
    network = ipaddress.IPv4Network(subnet)
    # Refuse overlap with *any* existing non-default IPv4 route. Never try to
    # repair conflicts, add addresses/routes manually, or alter firewalls.
    for route in json.loads(capture(["ip", "-j", "-4", "route", "show", "table", "all"])):
        destination = route.get("dst", "default")
        if destination != "default" and network.overlaps(ipaddress.IPv4Network(destination, strict=False)):
            raise RuntimeError("Requested subnet overlaps an existing host route")


def verify_network(identity: str, nonce: str, subnet: str, gateway: str) -> None:
    info = inspect("network", identity)
    require(info["Id"] == identity and info["Labels"].get(LABEL) == nonce
            and info["Driver"] == "bridge" and info["Scope"] == "local"
            and info["Internal"] and not info.get("EnableIPv6")
            and not info.get("Containers") and len(info["IPAM"]["Config"]) == 1,
            "Unexpected network configuration")
    allocation = info["IPAM"]["Config"][0]
    require(allocation["Subnet"] == subnet and allocation["Gateway"] == gateway,
            "Unexpected Docker IP allocation")
    # Docker owns the newly created bridge. Verify the gateway is actually a
    # local host address on that specific bridge, not a VM or remote daemon.
    link = "br-" + identity[:12]
    links = json.loads(capture(["ip", "-j", "-d", "link", "show", "dev", link]))
    require(len(links) == 1 and links[0]["linkinfo"]["info_kind"] == "bridge",
            "Expected a native Linux bridge interface")
    addresses = json.loads(capture(["ip", "-j", "-4", "addr", "show", "dev", link]))
    require(len(addresses) == 1 and any(
        address.get("local") == gateway and address.get("prefixlen") == ipaddress.IPv4Network(subnet).prefixlen
        for address in addresses[0]["addr_info"]), "Gateway is not assigned to the owned host bridge")


def verify_container(identity: str, nonce: str, network: str, root: Path, image: str) -> None:
    info = inspect("container", identity)
    host = info["HostConfig"]
    require(info["Id"] == identity and info["Config"]["Labels"].get(LABEL) == nonce
            and info["Image"] == image and info["Config"]["User"] == f"{os.geteuid()}:{os.getegid()}"
            and host["NetworkMode"] in (network, f"pcg-hybrid-{nonce}") and not host["Privileged"]
            and not host["PidMode"] and not host["UTSMode"] and host["IpcMode"] == "private"
            and host["CgroupnsMode"] == "private" and host["ReadonlyRootfs"]
            and not host["PublishAllPorts"] and not host["PortBindings"]
            and host["CapDrop"] == ["ALL"] and not host.get("CapAdd")
            and any(value in host["SecurityOpt"] for value in ("no-new-privileges", "no-new-privileges=true"))
            and not host.get("Devices") and not host.get("DeviceRequests")
            and host["RestartPolicy"]["Name"] in ("", "no"),
            "Unexpected container runtime isolation settings")
    # tmpfs may be absent from .Mounts; it is separately constrained below.
    mounts = [mount for mount in info["Mounts"] if mount["Type"] != "tmpfs"]
    require(len(mounts) == 1 and mounts[0]["Type"] == "bind"
            and mounts[0]["Source"] == str(root / "container")
            and mounts[0]["Destination"] == "/enrollment" and not mounts[0]["RW"]
            and host["Tmpfs"] == {"/tmp": "rw,nosuid,nodev,noexec,size=16m"},
            "Unexpected fixture mount")


def verify_workload(output: str, role: str) -> None:
    parent = re.findall(rf"^slot-{role}: app (\d+) ready; submitting$", output, re.MULTILINE)
    starts = re.findall(r"^Worker (\d+) started (\d+)$", output, re.MULTILINE)
    ends = re.findall(r"^Worker (\d+) finished (\d+)$", output, re.MULTILINE)
    require(len(parent) == len(starts) == len(ends) == 1
            and starts[0][0] == ends[0][0] != parent[0]
            and int(starts[0][1]) < int(ends[0][1])
            and len(re.findall(rf"^slot-{role}: checksum \d+$", output, re.MULTILINE)) == 1
            and f"slot-{role}: guard closed" in output,
            "Expected one spawned-worker completion and closed guard")


def stop_process(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    # Only the child session we launched. Escalation is cleanup, not grant
    # settlement or proof of containment. No ledger action follows.
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)


class Fixture:
    def __init__(self, root: Path, image: str, subnet: str, gateway: str, ports: tuple[int, int, int]):
        self.root = root
        self.image = image
        self.subnet = subnet
        self.gateway = gateway
        self.ports = ports
        self.nonce = secrets.token_hex(10)
        self.network = ""
        self.containers: dict[str, str] = {}
        self.native: list[subprocess.Popen] = []
        self.server: subprocess.Popen | None = None

    def launch(self, args: list[str], filename: str) -> subprocess.Popen:
        with (self.root / filename).open("xb") as log:
            return subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                    start_new_session=True)

    def setup(self) -> None:
        check_directory(self.root)
        require(len(set(self.ports)) == 3 and all(1024 <= p <= 65535 for p in self.ports),
                "Choose three distinct unprivileged ports")
        preflight(self.subnet)
        self.image = inspect("image", self.image)["Id"]
        require(self.image.startswith("sha256:") and ID.fullmatch(self.image[7:]) is not None,
                "Require a locally installed image ID")
        print(f"Unique Docker fixture label: {LABEL}={self.nonce}", flush=True)
        self.network = object_id(docker("network", "create", "--driver", "bridge", "--internal",
                                        "--subnet", self.subnet, "--gateway", self.gateway,
                                        "--label", f"{LABEL}={self.nonce}", f"pcg-hybrid-{self.nonce}"))
        verify_network(self.network, self.nonce, self.subnet, self.gateway)
        provision(self.root, self.subnet, self.gateway, self.ports)
        self.observe = json.loads((self.root / "operator/observe.json").read_text(encoding="ascii"))
        require(not list((self.root / "state").iterdir()), "Ledger is not empty")
        # Only this fresh random enrollment has been written; no app exists.
        # No bootstrap path for any pre-existing or uncertain domain.
        config = str(self.root / "coordinator/config.json")
        capture([*CLI, "bootstrap", "--config", config], timeout=30)
        self.start_coordinator("coordinator.log")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            self.check_server()
            try:
                result = self.status()
            except subprocess.CalledProcessError:
                time.sleep(0.2)
                continue  # readiness only; never retry admission/bootstrap
            self.drained(result)
            # Verify the three actual listening endpoints are the exact native
            # bridge address and not a wildcard/loopback/public interface.
            self.check_listeners()
            print("Coordinator READY; fresh committed snapshot active=queued=uncertain=0", flush=True)
            return
        raise RuntimeError("Coordinator did not reach READY")

    def check_server(self) -> None:
        require(self.server is not None and self.server.poll() is None, "Coordinator exited early")

    def start_coordinator(self, filename: str) -> subprocess.Popen:
        require(self.server is None or self.server.poll() is not None, "Coordinator still running")
        self.server = self.launch([*CLI, "serve", "--config",
                                   str(self.root / "coordinator/config.json")], filename)
        return self.server

    def check_listeners(self) -> None:
        listeners = capture(["ss", "-H", "-ltn"]).splitlines()
        endpoints = [line.split()[3] for line in listeners if len(line.split()) >= 5]
        for port in self.ports:
            require(f"{self.gateway}:{port}" in endpoints
                    and not any(endpoint in endpoints for endpoint in
                                (f"0.0.0.0:{port}", f"*:{port}", f"[::]:{port}")),
                    "Expected exact native private listener")

    def status(self, slot: str | None = None, *, allow_uncertain: bool = False) -> dict:
        self.check_server()
        args = [*CLI, "status", "--observe-url", self.observe["observe_url"],
                "--domain-id", self.observe["domain_id"],
                "--ca-file", str(self.root / "operator/ca.pem"),
                "--credential-file", str(self.root / "operator/admin.token"), "--json"]
        if slot:
            args.extend(["--slot-id", f"slot-{slot}"])
        data = json.loads(capture(args, timeout=8))
        result = data["result"]
        require(data["status"] == "ok" and result["domain_id"] == self.observe["domain_id"]
                and result["readiness"] == "READY" and result["budget_source"] == "OPERATOR_EXPLICIT"
                and 0 <= result["uncertain"] <= (result["active"] if allow_uncertain else 0)
                and 0 <= result["active"] <= 1
                and 0 <= result["queued"] <= (1 if slot else 2),
                "Unexpected committed status")
        if slot:
            require(result["scope"] == "slot" and result["slot_id"] == f"slot-{slot}"
                    and result["lanes"] == 1, "Unexpected slot scope")
        else:
            require(result["scope"] == "aggregate" and result["global_limit"] == 1,
                    "Unexpected global budget or scope")
        return result

    @staticmethod
    def drained(result: dict) -> None:
        require(result["active"] == result["queued"] == result["uncertain"] == 0,
                "Expected zero active/queued/uncertain counts")

    def start_app(self, role: str, seconds: int, round_no: int) -> subprocess.Popen | str:
        if role == "native":
            process = self.launch([sys.executable, str(APP), "--config", str(self.root / "native/shared.json"),
                                   "--seconds", str(seconds)], f"native-{round_no}.log")
            self.native.append(process)
            return process
        return self.start_container(
            ["--seconds", str(seconds)], f"container-{round_no}.log", str(round_no))

    def start_container_command(self, args: list[str], log_filename: str) -> str:
        return self.start_container(["/example/verify_mounts.py", "app", *args],
                                    log_filename, str(len(self.containers)), entrypoint=("--entrypoint", "python"))

    def start_container(self, args: list[str], log_filename: str, suffix: str, *,
                        entrypoint: tuple[str, ...] = ()) -> str:
        name = f"pcg-hybrid-{self.nonce}-{suffix}"
        identity = object_id(docker(
            "create", "--name", name, "--label", f"{LABEL}={self.nonce}", "--pull", "never",
            "--network", self.network, "--user", f"{os.geteuid()}:{os.getegid()}",
            "--init", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--ipc", "private", "--cgroupns", "private", "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,size=16m",
            "--mount", f"type=bind,src={self.root / 'container'},dst=/enrollment,readonly",
            *entrypoint, self.image, *args,
        ))
        # Register the returned ID immediately so verification failures still
        # clean up the owned container, never other workloads.
        self.containers[identity] = log_filename
        verify_container(identity, self.nonce, self.network, self.root, self.image)
        docker("start", identity)
        networks = inspect("container", identity)["NetworkSettings"]["Networks"]
        require(set(networks) == {f"pcg-hybrid-{self.nonce}"}
                and next(iter(networks.values()))["NetworkID"] == self.network,
                "Container is not attached exclusively to owned bridge")
        return identity

    def poll_app(self, app: subprocess.Popen | str) -> int | None:
        if not isinstance(app, str):
            return app.poll()
        state = inspect("container", app)["State"]
        if state["Running"]:
            return None
        require(state["Status"] == "exited", "Unexpected container state")
        return state["ExitCode"]

    def wait_for(self, predicate, timeout: float, apps: tuple, message: str) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            require(all(self.poll_app(app) is None for app in apps), "App exited before contention was observed")
            if predicate():
                return
            time.sleep(0.2)
        raise RuntimeError(message)

    def round(self, lead: str, round_no: int) -> None:
        other = "container" if lead == "native" else "native"
        leader = self.start_app(lead, 20, round_no)
        self.wait_for(lambda: self.status(lead)["active"] == 1, 20, (leader,), "Leader did not acquire")
        follower = self.start_app(other, 1, round_no)

        def overlap() -> bool:
            aggregate = self.status()
            if aggregate["active"] != 1 or aggregate["queued"] != 1:
                return False
            first, second = self.status(lead), self.status(other)
            return first["active"] == 1 and first["queued"] == 0 and second["active"] == 0 and second["queued"] == 1

        self.wait_for(overlap, 15, (leader, follower), "Did not observe directional contention")
        print(f"{lead} active, {other} queued: G=1 active=1 queued=1", flush=True)
        deadline = time.monotonic() + 65
        while time.monotonic() < deadline:
            codes = [self.poll_app(app) for app in (leader, follower)]
            require(all(code in (None, 0) for code in codes), "Application did not exit normally")
            self.status()
            if codes == [0, 0]:
                self.drained(self.status())
                for role in ("native", "container"):
                    result = self.status(role)
                    self.drained(result)
                    require(result["registration_status"] == "CLOSED", "Slot registration not closed")
                verify_workload((self.root / f"native-{round_no}.log").read_text(encoding="utf-8"), "native")
                container = leader if lead == "container" else follower
                require(isinstance(container, str), "Expected owned container")
                output = docker("logs", container)
                with (self.root / self.containers[container]).open("xb") as log:
                    log.write(output.encode("utf-8"))
                verify_workload(output, "container")
                print(f"Round {round_no}: both apps exited 0; committed counts drained and slots CLOSED", flush=True)
                return
            time.sleep(0.25)
        raise RuntimeError("Applications did not finish within finite deadline")

    def cleanup(self, succeeded: bool) -> bool:
        clean = True
        for process in self.native:
            try:
                stop_process(process)
            except (OSError, subprocess.SubprocessError):
                clean = False
        for identity, filename in self.containers.items():
            try:
                # Capture only this fixture's application output, not inspect
                # dumps or credentials. A failed log read still attempts rm.
                try:
                    path = self.root / filename
                    if not path.exists():
                        with path.open("xb") as log:
                            output = docker("logs", identity)
                            log.write(output.encode("utf-8"))
                    if succeeded:
                        verify_workload(path.read_text(encoding="utf-8"), "container")
                except (OSError, subprocess.SubprocessError, RuntimeError):
                    clean = False
                docker("rm", "-f", identity)
            except (OSError, subprocess.SubprocessError):
                clean = False
        if self.server is not None:
            try:
                stop_process(self.server)
                if succeeded and self.server.returncode != 0:
                    clean = False
            except (OSError, subprocess.SubprocessError):
                clean = False
        if self.network:
            try:
                docker("network", "rm", self.network)
            except (OSError, subprocess.SubprocessError):
                clean = False
        return clean


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True, help="New absolute path under protected home")
    parser.add_argument("--image", required=True, help="Prebuilt local fixture image; never pulled by this script")
    parser.add_argument("--subnet", required=True, help="Unused small RFC1918 IPv4 subnet")
    parser.add_argument("--gateway", required=True, help="Exact private bridge gateway inside that subnet")
    parser.add_argument("--ports", type=int, nargs=3, default=(8743, 8744, 8745),
                        metavar=("ACQUIRE", "OBSERVE", "SETTLEMENT"))
    args = parser.parse_args()
    try:
        require_native_linux()
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    os.umask(0o077)
    try:
        subnet, gateway = bridge_values(args.subnet, args.gateway)
    except ValueError as error:
        parser.error(str(error))
    fixture = Fixture(args.directory, args.image, subnet, gateway, tuple(args.ports))

    def interrupted(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    success = False
    try:
        fixture.setup()
        fixture.round("native", 1)
        fixture.round("container", 2)
        success = True
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
        print(f"Hybrid smoke refused or failed ({type(exc).__name__}).", file=sys.stderr)
        if isinstance(exc, RuntimeError):
            print(str(exc), file=sys.stderr)
    finally:
        # Defer additional termination requests during bounded best-effort
        # cleanup. If forcibly terminated, the printed label identifies only
        # candidates for manual review; never adopt or remove unknown objects.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        clean = fixture.cleanup(success)
    print("Retain all fixture files and ledger; no recovery or reset performed.", flush=True)
    if not clean:
        print("Incomplete cleanup/output verification; inspect only the exact fixture objects.", file=sys.stderr)
    if success and clean:
        print("PASS: finite synthetic native Linux + container contention smoke (both directions); not certification.")
    return 0 if success and clean else 1


if __name__ == "__main__":
    raise SystemExit(main())

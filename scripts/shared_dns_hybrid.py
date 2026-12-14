"""Historical private mixed numeric-loopback/embedded-DNS witness.

Requires existing local base image, approved compatible wheelhouse, installed
same-candidate coordinator extra and authorized disposable isolated host.
One dedicated ordinary private bridge, with exact loopback host publishing.
Unlike the Compose-only witness, this bridge is NOT internal or egress-isolated.
No external targets, no pull, no host network/firewall/route edits. Actual DNS,
numeric TCP and verified TLS are observed in two retained client processes.
This is sequential private-client RPC, not real worker/guard contention,
resolver-stall, maximum-lane, hostile-peer reachability or performance proof.
The fixture below preserves the earlier DNS endpoints for evidence replay on
their recorded source revision. The current public profile uses
shared_mixed_dns_backend.py with one DNS Guard and numeric administration.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time

if __package__:
    from .shared_deployment_smoke import ComposeSmoke, EXAMPLE, ROOT, environment, require, run
    from .shared_dns_compose import address_of, check_change, wait_phase
    from .shared_dns_hybrid_client import PORTS
else:
    from shared_deployment_smoke import ComposeSmoke, EXAMPLE, ROOT, environment, require, run
    from shared_dns_compose import address_of, check_change, wait_phase
    from shared_dns_hybrid_client import PORTS


def check_engine(info: dict, kernel: str) -> None:
    require(info["OSType"] == "linux" and info["Architecture"] in ("x86_64", "amd64")
            and info["KernelVersion"] == kernel and "desktop" not in info["OperatingSystem"].lower()
            and not any("rootless" in opt or "userns" in opt for opt in info.get("SecurityOptions", []) or []),
            "Expected native local x86_64 Linux Docker engine without UID remapping")


def preflight() -> None:
    require(sys.platform == "linux" and platform.machine() == "x86_64" and os.geteuid() != 0,
            "Require non-root actual native Linux x86_64")
    kernel = os.uname()
    require(not any(marker in (kernel.release + kernel.version).lower() for marker in ("wsl", "microsoft"))
            and not ({"WSL_INTEROP", "WSL_DISTRO_NAME"} & os.environ.keys())
            and not Path("/.dockerenv").exists() and not Path("/run/.containerenv").exists(),
            "WSL and containerized host invocation are outside scope")
    # Override inherited remote/alternate context before invoking any Docker
    # tool, including the existing image build and project cleanup helper.
    for key in ("DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "BUILDX_BUILDER",
                "BUILDKIT_HOST", "DOCKER_DEFAULT_PLATFORM"):
        os.environ.pop(key, None)
    os.environ["DOCKER_HOST"] = "unix:///var/run/docker.sock"
    os.environ["BUILDX_BUILDER"] = "default"
    require(stat.S_ISSOCK(Path("/var/run/docker.sock").stat().st_mode), "Expected local Docker Unix socket")
    check_engine(json.loads(run("docker", "info", "--format", "{{json .}}", capture=True).stdout), kernel.release)
    import pycompute_guard
    require(not Path(pycompute_guard.__file__).resolve().is_relative_to(ROOT),
            "Native witness requires installed same-candidate package")
    environment("x86_64")


def provision(root: Path) -> None:
    run(sys.executable, str(EXAMPLE / "provision.py"), str(root))
    # The example is DNS-only. Issue a separate fresh dual-SAN fixture CA/leaf
    # before bootstrap; do not alter the accepted example or any live config.
    ca = root / "offline-ca"
    with tempfile.TemporaryDirectory(prefix="dual-san-", dir=ca) as temp:
        work = Path(temp)
        (work / "req.cnf").write_text("[req]\ndistinguished_name=dn\n[dn]\n")
        (work / "leaf.ext").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:coordinator,IP:127.0.0.1\n")

        def openssl(*args):
            subprocess.run(["openssl", *args], cwd=work, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, check=True)

        openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-config", "req.cnf", "-subj", "/CN=Synthetic Hybrid DNS CA", "-days", "2",
                "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout", "ca.key", "-out", "ca.pem")
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", "req.cnf",
                "-subj", "/CN=Synthetic Hybrid DNS Coordinator", "-keyout", "server.key", "-out", "server.csr")
        openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-set_serial", "1", "-days", "2", "-extfile", "leaf.ext", "-out", "server.pem")
        for filename in ("server.key", "server.pem"):
            (root / "coordinator" / filename).write_bytes((work / filename).read_bytes())
        for role in ("app-a", "app-b", "operator", "offline-ca"):
            (root / role / "ca.pem").write_bytes((work / "ca.pem").read_bytes())
    san = run("openssl", "x509", "-in", str(root / "coordinator/server.pem"), "-noout",
              "-ext", "subjectAltName", capture=True).stdout.splitlines()
    require(len(san) == 2 and set(san[1].strip().split(", ")) ==
            {"DNS:coordinator", "IP Address:127.0.0.1"}, "Expected exact dual SAN leaf")
    config_file = root / "coordinator/config.json"
    config = json.loads(config_file.read_text())
    native_file = root / "app-a/shared.json"
    native = json.loads(native_file.read_text())
    dns_file = root / "app-b/shared.json"
    dns = json.loads(dns_file.read_text())
    observe_file = root / "operator/observe.json"
    observe = json.loads(observe_file.read_text())
    for listener, port in zip(("acquire", "observe", "settlement"), PORTS):
        config["transport"][listener + "_authorities"] = [f"coordinator:{port}", f"127.0.0.1:{port}"]
        native[listener + "_url"] = f"https://127.0.0.1:{port}"
        dns[listener + "_url"] = f"https://coordinator:{port}"
    observe["observe_url"] = f"https://coordinator:{PORTS[1]}"
    for key, filename in (("ca_file", "ca.pem"), ("credential_file", "slot.token")):
        native[key] = str(native_file.parent / filename)
    config_file.write_text(json.dumps(config, indent=2) + "\n")
    native_file.write_text(json.dumps(native, indent=2) + "\n")
    dns_file.write_text(json.dumps(dns, indent=2) + "\n")
    observe_file.write_text(json.dumps(observe, indent=2) + "\n")
    require(not list((root / "state").iterdir()), "Expected new empty ledger")


def published_ports() -> dict:
    return {f"{port}/tcp": [{"HostIp": "127.0.0.1", "HostPort": str(port)}] for port in PORTS}


def check_ports(value: dict, coordinator: bool) -> None:
    host = value["HostConfig"]
    expected = published_ports() if coordinator else {}
    require((host["PortBindings"] or {}) == expected and not host["PublishAllPorts"],
            "Unexpected published host bindings")
    require((value["NetworkSettings"]["Ports"] or {}) == expected, "Unexpected effective published ports")


def check_dns_search(host: dict) -> None:
    """Check actual engine configuration, not merely the Compose request."""
    require(host.get("DnsSearch") == ["."], "Expected only root DNS search suffix")


def check_compose_topology(value: dict, project: str) -> None:
    """Fail closed on the effective, merged Compose model before creating it."""
    network_name = f"{project}_budget"
    require(set(value["networks"]) == {"budget"}, "Expected exactly one Compose bridge")
    network = value["networks"]["budget"]
    require(network.get("name") == network_name and network.get("driver") == "bridge"
            and network.get("internal", False) is False and not network.get("external")
            and network.get("enable_ipv4", True) is True
            and not network.get("enable_ipv6") and not network.get("driver_opts")
            and not network.get("ipam"), "Expected fresh dedicated ordinary private bridge")
    services = value["services"]
    require(set(services) == {"coordinator", "app-a", "app-b", "holder", "bootstrap", "operator"},
            "Unexpected Compose services")
    for name, service in services.items():
        if name == "bootstrap":
            require(service.get("network_mode") == "none" and not service.get("networks"),
                    "Expected offline bootstrap")
        else:
            require(not service.get("network_mode") and set(service.get("networks", {})) == {"budget"},
                    "Unexpected service network")
        if name == "app-b":
            require(service.get("dns_search") == ["."], "Expected only root DNS search suffix")
        ports = service.get("ports", [])
        if name == "coordinator":
            require(len(ports) == len(PORTS) and all(
                port.get("host_ip") == "127.0.0.1" and port.get("protocol") == "tcp"
                and port.get("target") in PORTS and str(port.get("published")) == str(port.get("target"))
                for port in ports) and {port["target"] for port in ports} == set(PORTS),
                "Expected three exact loopback-only Compose port mappings")
        else:
            require(not ports, "Unexpected Compose host publishing")


def check_private_bridge(network: dict, project: str) -> None:
    """Check owned ordinary bridge identity; this does not prove isolation."""
    labels = network["Labels"]
    require(network["Name"] == f"{project}_budget"
            and network["Driver"] == "bridge" and network["Scope"] == "local"
            and network["Internal"] is False and network.get("EnableIPv4", True) is True
            and not network.get("EnableIPv6")
            and not network.get("Ingress") and not network.get("Options")
            and labels.get("com.docker.compose.project") == project
            and labels.get("com.docker.compose.network") == "budget",
            "Expected owned ordinary native bridge (not internal or egress-isolated)")


def check_membership(value: dict, container: str, network: dict) -> None:
    networks = value["NetworkSettings"]["Networks"]
    name = network["Name"]
    require(value["HostConfig"]["NetworkMode"] == name and set(networks) == {name},
            "Unexpected network membership")
    endpoint = networks[name]
    require(endpoint["NetworkID"] == network["Id"] and container in network["Containers"]
            and endpoint["EndpointID"] == network["Containers"][container]["EndpointID"],
            "Container not attached to owned bridge")


class HybridSmoke(ComposeSmoke):
    def __init__(self, parent: Path):
        super().__init__(parent)
        self.override = parent / "hybrid.json"
        # Address holder receives no enrollment, credential, ledger or host mount.
        self.override.write_text(json.dumps({"services": {
            "coordinator": {"ports": [f"127.0.0.1:{port}:{port}/tcp" for port in PORTS]},
            # Explicitly suppress the runner's inherited search domains for the
            # retained DNS client only. Preserve Docker's embedded resolver.
            "app-b": {"dns_search": ["."]},
            "holder": {"image": self.image, "pull_policy": "never",
                       "user": f"{os.geteuid()}:{os.getegid()}", "init": True,
                       "read_only": True, "cap_drop": ["ALL"],
                       "security_opt": ["no-new-privileges:true"], "restart": "no",
                       "tmpfs": ["/tmp:rw,nosuid,nodev,noexec,size=16m"],
                       "networks": ["budget"], "entrypoint": ["python", "-c"],
                       "command": ["import time; time.sleep(150)"]},
        }, "networks": {"budget": {"internal": False}}}))
        self.network_id: str | None = None
        self.native: subprocess.Popen | None = None
        self.native_log = parent / "native.log"
        self.native_signal = parent / "native-second"

    def compose(self, *args: str, **kwargs):
        return run("docker", "compose", "--project-name", self.project, "-f", str(EXAMPLE / "compose.yaml"),
                   "-f", str(self.override), *args, env=self.env, **kwargs)

    def settings(self, container: str, service: str):
        value = self.inspect(container)
        host = value["HostConfig"]
        coordinator = service == "coordinator"
        check_ports(value, coordinator)
        if service == "app-b":
            check_dns_search(host)
        require(value["Config"]["User"] == f"{os.geteuid()}:{os.getegid()}"
                and host["ReadonlyRootfs"] and host["CapDrop"] == ["ALL"] and not host.get("CapAdd")
                and not host["Privileged"] and not host.get("Devices") and not host.get("DeviceRequests")
                and not host["PidMode"] and host["IpcMode"] == "private"
                and not host.get("UTSMode")
                and any(option in {"no-new-privileges:true", "no-new-privileges=true"}
                        for option in host["SecurityOpt"]), "Unexpected container runtime restrictions")
        require(host["Tmpfs"] == {"/tmp": "rw,nosuid,nodev,noexec,size=16m"},
                "Unexpected temporary storage")
        check_membership(value, container, self.net())
        actual = {mount["Destination"]: (mount["Source"], mount["RW"], mount["Type"])
                  for mount in value["Mounts"] if mount["Type"] != "tmpfs"}
        expected = {} if service == "holder" else {"/enrollment": (str(self.root / service), False, "bind")}
        if coordinator:
            expected["/ledger"] = (str(self.root / "state"), True, "bind")
        require(actual == expected, "Unexpected receiving mounts")

    def net(self) -> dict:
        network = json.loads(run("docker", "network", "inspect", f"{self.project}_budget", capture=True).stdout)[0]
        check_private_bridge(network, self.project)
        if self.network_id is None:
            self.network_id = network["Id"]
        require(network["Id"] == self.network_id, "Unexpected replacement of owned bridge")
        # Verify the actual bridge exists on this host (not a Docker VM).
        link = "br-" + network["Id"][:12]
        links = json.loads(run("ip", "-j", "-d", "link", "show", "dev", link, capture=True).stdout)
        require(len(links) == 1 and links[0]["linkinfo"]["info_kind"] == "bridge",
                "Expected actual native host bridge")
        return network

    def coordinator_address(self, container: str) -> str:
        self.settings(container, "coordinator")
        require(container in self.net()["Containers"], "Coordinator not on owned bridge")
        return address_of(self.inspect(container), f"{self.project}_budget", coordinator=True)

    def launch_native(self):
        helper = Path(__file__).with_name("shared_dns_hybrid_client.py")
        with self.native_log.open("xb") as log:
            self.native = subprocess.Popen([sys.executable, "-u", str(helper), "native",
                str(self.root / "app-a/shared.json"), str(self.native_signal), "127.0.0.1"],
                stdin=subprocess.DEVNULL, stdout=log, stderr=None, start_new_session=True)

    def native_phase(self, index: int):
        def report_if_complete():
            # A concurrent read may see a partially written final line.
            rows = self.native_log.read_text().splitlines(keepends=True)
            if len(rows) <= index or not rows[index].endswith("\n"):
                return None
            report = json.loads(rows[index])
            require(report["phase"] == ("first", "second")[index] and report["role"] == "native",
                    "Unexpected native witness phase")
            return report

        end = time.monotonic() + 40
        while time.monotonic() < end:
            report = report_if_complete()
            if report is not None:
                return report
            if self.native.poll() is not None:
                # The final report may have been flushed since the first read.
                report = report_if_complete()
                require(report is not None, "Native witness exited early")
                return report
            time.sleep(.1)
        raise RuntimeError("Native witness phase did not complete")

    def cleanup(self):
        try:
            if self.native is not None and self.native.poll() is None:
                try:
                    os.killpg(self.native.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    self.native.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(self.native.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    self.native.wait(timeout=5)
        finally:
            super().cleanup()


def client_source() -> str:
    # Load the unchanged Compose resource/NSS helper as a named in-memory
    # module; no additional enrollment mounts or image modifications.
    base = Path(__file__).with_name("shared_dns_witness.py").read_text()
    client = Path(__file__).with_name("shared_dns_hybrid_client.py").read_text()
    return ("import types, sys\n"
            "module=types.ModuleType('shared_dns_witness')\n"
            "sys.modules[module.__name__]=module\n"
            f"exec(compile({base!r}, 'shared_dns_witness.py', 'exec'), module.__dict__)\n"
            f"exec(compile({client!r}, 'shared_dns_hybrid_client.py', 'exec'), globals())\n")


def exercise(smoke: HybridSmoke) -> None:
    provision(smoke.root)
    check_compose_topology(json.loads(smoke.compose("--profile", "*", "config", "--format", "json", capture=True).stdout),
                           smoke.project)
    existing = run("docker", "network", "ls", "--format", "{{.Name}}", capture=True).stdout.splitlines()
    require(f"{smoke.project}_budget" not in existing, "Expected fresh bridge name")
    smoke.compose_started = True
    bootstrap = smoke.output("run", "-d", "--no-deps", "--name", f"{smoke.project}-bootstrap", "bootstrap")
    require(smoke.inspect(bootstrap)["HostConfig"]["NetworkMode"] == "none", "Bootstrap not offline")
    smoke.wait_exit(bootstrap, "bootstrap")
    run("docker", "rm", bootstrap)
    smoke.compose("up", "-d", "--no-deps", "coordinator")
    original = smoke.container("coordinator")
    old_ip = smoke.coordinator_address(original)
    require(set(smoke.net()["Containers"]) == {original}, "Unexpected initial network endpoints")
    smoke.drained(startup=True)
    require(set(smoke.net()["Containers"]) == {original}, "Unexpected initial network endpoints")
    smoke.launch_native()
    native_first = smoke.native_phase(0)
    smoke.drained()

    client = smoke.output("run", "-d", "--no-deps", "--name", f"{smoke.project}-dns-client",
                          "app-b", "python", "-u", "-c", client_source(), "container",
                          "/enrollment/shared.json", "/tmp/next-ip", old_ip)
    smoke.settings(client, "app-b")
    address_of(smoke.inspect(client), f"{smoke.project}_budget", coordinator=False)
    require(set(smoke.net()["Containers"]) == {original, client}, "Unexpected client network endpoints")
    dns_first = wait_phase(smoke, client, 0)
    require(dns_first["metrics"]["ip"] == old_ip, "Unexpected first inspected DNS address")
    smoke.drained()
    smoke.closed_slots()

    smoke.compose("stop", "coordinator", timeout=50)
    smoke.wait_exit(original, "original coordinator")
    smoke.compose("rm", "-f", "coordinator")
    holder = smoke.output("run", "-d", "--no-deps", "--name", f"{smoke.project}-address-holder",
                          "holder")
    smoke.settings(holder, "holder")
    holder_ip = address_of(smoke.inspect(holder), f"{smoke.project}_budget", coordinator=False)
    smoke.compose("up", "-d", "--no-deps", "coordinator")
    replacement = smoke.container("coordinator")
    require(replacement != original, "Coordinator not recreated")
    new_ip = smoke.coordinator_address(replacement)
    check_change(old_ip, holder_ip, new_ip)
    require(set(smoke.net()["Containers"]) == {replacement, client, holder},
            "Unexpected replacement network endpoints")
    smoke.drained(startup=True)
    require(set(smoke.net()["Containers"]) == {replacement, client, holder}
            and smoke.state(client)["Running"] and smoke.state(holder)["Running"]
            and smoke.native.poll() is None, "Expected retained clients and owned network membership")

    pending = smoke.native_signal.with_suffix(".pending")
    pending.write_text("127.0.0.1")
    pending.rename(smoke.native_signal)
    native_second = smoke.native_phase(1)
    require(smoke.native.wait(timeout=10) == 0, "Native retained client exit failure")
    smoke.drained()
    run("docker", "exec", client, "python", "-c",
        "from pathlib import Path; import sys; p=Path('/tmp/next-ip.tmp'); "
        "p.write_text(sys.argv[1]); p.rename('/tmp/next-ip')", new_ip)
    dns_second = wait_phase(smoke, client, 1)
    smoke.wait_exit(client, "retained DNS client")
    require(native_first["pid"] == native_second["pid"] and dns_first["pid"] == dns_second["pid"]
            and native_first["metrics"]["ip"] == native_second["metrics"]["ip"] == "127.0.0.1"
            and dns_second["metrics"]["ip"] == new_ip, "Missing same-process replacement observation")
    smoke.drained()
    # Distinct original registrations are CLOSED at generation 2.
    for slot in ("slot-a", "slot-b"):
        if __package__:
            from .shared_deployment_smoke import SLOT_STATUS
        else:
            from shared_deployment_smoke import SLOT_STATUS
        fields = smoke.status("python", "-c", SLOT_STATUS, slot)
        require(fields["slot_id"] == slot and fields["generation"] == 2
                and fields["registration_status"] == "CLOSED"
                and (fields["active"], fields["queued"], fields["uncertain"]) == (0, 0, 0),
                "Expected durable closed replacement generation")
    smoke.compose("stop", "coordinator", timeout=50)
    smoke.wait_exit(replacement, "replacement coordinator")
    print(json.dumps({"scope": __doc__, "old_ipv4": old_ip, "holder_ipv4": holder_ip, "new_ipv4": new_ip,
                      "network_internal": False, "network_driver": "bridge",
                      "network_scope": "local", "dedicated_private_bridge": True,
                      "egress_isolation_verified": False, "dual_san": True,
                      "published_bindings": published_ports(),
                      "native_first": native_first, "native_second": native_second,
                      "dns_first": dns_first, "dns_second": dns_second}), flush=True)


@contextmanager
def cleanup_on_signal(smoke: HybridSmoke, parent: Path):
    """Route normal termination through bounded, project-local cleanup."""
    def interrupted(signum, _frame):
        raise SystemExit(128 + signum)

    previous = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGINT, signal.SIGTERM)}
    success = False
    try:
        yield
        success = True
    finally:
        # Further ordinary termination requests must not interrupt cleanup.
        for sig in previous:
            signal.signal(sig, signal.SIG_IGN)
        try:
            smoke.cleanup()
        except BaseException:
            success = False
            raise
        finally:
            try:
                if success:
                    shutil.rmtree(parent)
                else:
                    print(f"Failed synthetic fixture retained at {parent}; protect enrollment and ledger.", flush=True)
            finally:
                for sig, handler in previous.items():
                    signal.signal(sig, handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheelhouse", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    preflight()
    parent = Path(tempfile.mkdtemp(prefix=".pcg-dns-hybrid-", dir=Path.home())).resolve()
    smoke = HybridSmoke(parent)
    with cleanup_on_signal(smoke, parent):
        smoke.build("x86_64", args.wheelhouse)
        exercise(smoke)
    print("Hybrid native-loopback/embedded-DNS sequential resource witness PASS (noncertifying).", flush=True)


if __name__ == "__main__":
    main()

"""Opt-in finite Compose embedded-DNS/address-change resource witness.

Requires existing local base image and compatible wheelhouse; no image pull or
network dependency acquisition. Operates only on freshly provisioned uniquely
named resources. Not a backend-stall, maximum-lane, hybrid or performance gate.
"""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
from pathlib import Path
import shutil
import tempfile
import sys
import time

if __package__:
    from .shared_deployment_smoke import ComposeSmoke, EXAMPLE, environment, require, run
else:
    from shared_deployment_smoke import ComposeSmoke, EXAMPLE, environment, require, run


def address_of(container: dict, network: str, *, coordinator: bool) -> str:
    networks = container["NetworkSettings"]["Networks"]
    require(set(networks) == {network}, "Unexpected fixture network")
    endpoint = networks[network]
    require(("coordinator" in (endpoint.get("Aliases") or [])) == coordinator,
            "Unexpected coordinator DNS alias")
    return str(ipaddress.IPv4Address(endpoint["IPAddress"]))


def check_change(old: str, holder: str, new: str) -> None:
    require(len({holder, new}) == 2 and old != new,
            "Old and replacement coordinator must have different inspected IPv4 addresses")


def wait_phase(smoke: ComposeSmoke, client: str, index: int) -> dict:
    end = time.monotonic() + 40
    while time.monotonic() < end:
        rows = run("docker", "logs", client, capture=True).stdout.splitlines()
        if len(rows) > index:
            report = json.loads(rows[index])
            require(report["phase"] == ("first", "second")[index], "Unexpected witness phase")
            return report
        if not smoke.state(client)["Running"]:
            # Final log may have been flushed after the previous log read.
            rows = run("docker", "logs", client, capture=True).stdout.splitlines()
            require(len(rows) > index, "DNS witness client exited early")
            report = json.loads(rows[index])
            require(report["phase"] == ("first", "second")[index], "Unexpected witness phase")
            return report
        time.sleep(.1)
    raise RuntimeError("Witness phase did not complete")


def exercise(smoke: ComposeSmoke) -> None:
    run(sys.executable, str(EXAMPLE / "provision.py"), str(smoke.root))
    smoke.compose("config", "--quiet")
    require(not list((smoke.root / "state").iterdir()), "Expected fresh ledger")
    # Check the actual issued public leaf, not just the provisioner's template.
    san = run("openssl", "x509", "-in", str(smoke.root / "coordinator/server.pem"),
              "-noout", "-ext", "subjectAltName", capture=True).stdout.splitlines()
    require(len(san) == 2 and san[1].strip() == "DNS:coordinator", "Expected DNS-only leaf")
    smoke.compose_started = True
    bootstrap = smoke.output("run", "-d", "--no-deps", "--name", f"{smoke.project}-bootstrap", "bootstrap")
    require(smoke.inspect(bootstrap)["HostConfig"]["NetworkMode"] == "none", "Bootstrap not offline")
    smoke.wait_exit(bootstrap, "bootstrap")
    run("docker", "rm", bootstrap)
    smoke.compose("up", "-d", "--no-deps", "coordinator")
    network_name = f"{smoke.project}_budget"

    def net() -> dict:
        network = json.loads(run("docker", "network", "inspect", network_name, capture=True).stdout)[0]
        require(network["Internal"] and network["Driver"] == "bridge"
                and network["Labels"]["com.docker.compose.project"] == smoke.project,
                "Expected project-owned internal bridge")
        return network

    def coordinator_address(container: str) -> str:
        smoke.settings(container, "coordinator")
        network = net()
        require(container in network["Containers"], "Coordinator missing from owned network")
        return address_of(smoke.inspect(container), network_name, coordinator=True)

    original = smoke.container("coordinator")
    old_ip = coordinator_address(original)
    smoke.drained(startup=True)
    require(set(net()["Containers"]) == {original}, "Unexpected initial network endpoints")
    source = Path(__file__).with_name("shared_dns_witness.py").read_text()
    client = smoke.output("run", "-d", "--no-deps", "--name", f"{smoke.project}-dns-client",
                          "app-a", "python", "-u", "-c", source, old_ip)
    smoke.settings(client, "app-a")
    address_of(smoke.inspect(client), network_name, coordinator=False)
    require(set(net()["Containers"]) == {original, client}, "Unexpected witness network endpoints")
    first = wait_phase(smoke, client, 0)
    require(first["metrics"]["ip"] == old_ip, "First observation did not match inspected address")

    smoke.compose("stop", "coordinator", timeout=50)
    smoke.wait_exit(original, "original coordinator")
    smoke.compose("rm", "-f", "coordinator")
    # A fresh non-listening holder consumes an address before service recreation,
    # encouraging allocation away from the old IP without touching host IPAM.
    holder = smoke.output("run", "-d", "--no-deps", "--name", f"{smoke.project}-address-holder",
                          "app-b", "python", "-c", "import time; time.sleep(150)")
    smoke.settings(holder, "app-b")
    holder_ip = address_of(smoke.inspect(holder), network_name, coordinator=False)
    smoke.compose("up", "-d", "--no-deps", "coordinator")
    replacement = smoke.container("coordinator")
    require(replacement != original, "Coordinator was not recreated")
    new_ip = coordinator_address(replacement)
    check_change(old_ip, holder_ip, new_ip)
    smoke.drained(startup=True)
    require(set(net()["Containers"]) == {replacement, client, holder},
            "Unexpected endpoints on private network")
    require(smoke.state(client)["Running"] and smoke.state(holder)["Running"],
            "Client or address holder not alive")
    run("docker", "exec", client, "python", "-c",
        "from pathlib import Path; import sys; p=Path('/tmp/next-ip.tmp'); "
        "p.write_text(sys.argv[1]); p.rename('/tmp/next-ip')", new_ip)
    second = wait_phase(smoke, client, 1)
    smoke.wait_exit(client, "same-process DNS client")
    require(second["pid"] == first["pid"] and second["metrics"]["ip"] == new_ip,
            "Missing same-process observation of replacement address")
    smoke.drained()
    smoke.compose("stop", "coordinator", timeout=50)
    smoke.wait_exit(replacement, "replacement coordinator")
    print(json.dumps({"scope": "finite Compose internal DNS sequential attempts; sampled own-process "
                      "resources, not actual resolver stalls, maximum lanes or hybrid",
                      "old_ipv4": old_ip, "holder_ipv4": holder_ip, "new_ipv4": new_ip,
                      "network_internal": True, "dns_only_san": True, "first": first, "second": second}),
          flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--machine", required=True, choices=("x86_64", "arm64"))
    parser.add_argument("--wheelhouse", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    environment(args.machine)
    parent = Path(tempfile.mkdtemp(prefix=".pcg-dns-compose-", dir=Path.home())).resolve()
    smoke = ComposeSmoke(parent)
    try:
        smoke.build(args.machine, args.wheelhouse)
        exercise(smoke)
    finally:
        # Remove only these owned fixtures, including disposable enrollment, once
        # containers have been removed. No global prune or external network calls.
        smoke.cleanup()
        shutil.rmtree(parent)
    print("Compose embedded DNS resource witness PASS (noncertifying).", flush=True)


if __name__ == "__main__":
    main()

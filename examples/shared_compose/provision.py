"""Offline provisioner for a fresh, disposable, synthetic fixture directory."""
from __future__ import annotations

import argparse
from ipaddress import IPv4Network
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess


def write(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data)
    path.chmod(0o600)


def write_json(path: Path, value: object) -> None:
    write(path, (json.dumps(value, indent=2) + "\n").encode("ascii"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="NEW absolute directory, outside the source checkout")
    parser.add_argument("--subnet", type=IPv4Network, default=IPv4Network("172.30.240.0/28"),
                        help="Unused private IPv4 /28 for the isolated bridge")
    args = parser.parse_args()
    root = args.directory
    subnet = args.subnet
    private = tuple(map(IPv4Network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))
    if subnet.prefixlen != 28 or not any(subnet.subnet_of(network) for network in private):
        parser.error("choose an unused RFC 1918 IPv4 /28")
    address = str(subnet.network_address + 2)
    if os.geteuid() == 0 or not root.is_absolute() or root != root.resolve():
        parser.error("run as a non-root caller with a canonical absolute path")
    parent = root.parent.stat()
    if parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) & 0o022:
        parser.error("the immediate parent must be caller-owned and not group/world-writable")
    checkout = Path(__file__).resolve().parents[2]
    if root.is_relative_to(checkout):
        parser.error("keep generated fixture material outside the source checkout")

    os.umask(0o077)
    # mkdir(exist_ok=False) is intentional: never adopt, overwrite, or remove
    # an existing directory, even after incomplete provisioning.
    root.mkdir(mode=0o700)
    write_json(root / "network.json", {
        "services": {"coordinator": {"networks": {"budget": {"ipv4_address": address}}}},
        "networks": {"budget": {"ipam": {"config": [{"subnet": str(subnet)}]}}},
    })
    for name in ("coordinator", "state", "app-a", "app-b", "operator", "offline-ca"):
        (root / name).mkdir(mode=0o700)
    ca = root / "offline-ca"

    def openssl(*args: str) -> None:
        subprocess.run(["openssl", *args], cwd=ca, check=True, timeout=30,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)

    write(ca / "req.cnf", b"[req]\ndistinguished_name=dn\n[dn]\n")
    openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-config", "req.cnf", "-subj", "/CN=Synthetic Compose CA", "-days", "7",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", "req.cnf",
            "-subj", "/CN=Synthetic Compose Coordinator", "-keyout", "server.key",
            "-out", "server.csr")
    write(ca / "leaf.ext", (
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
        f"extendedKeyUsage=serverAuth\nsubjectAltName=IP:{address}\n"
    ).encode("ascii"))
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-set_serial", "1", "-days", "7", "-extfile", "leaf.ext", "-out", "server.pem")
    for filename in ("server.key", "server.pem"):
        write(root / "coordinator" / filename, (ca / filename).read_bytes())
        (ca / filename).unlink()
    # Fixture-only CA signing key: not mounted or kept after issuance.
    (ca / "ca.key").unlink()

    domain = secrets.token_hex(16)
    urls = {key + "_url": f"https://{address}:{port}"
            for key, port in (("acquire", 8743), ("observe", 8744), ("settlement", 8745))}
    projects = []
    for letter in ("a", "b"):
        app = root / f"app-{letter}"
        slot = f"slot-{letter}"
        project = f"project-{letter}"
        token = secrets.token_hex(32).encode("ascii")
        write(root / "coordinator" / f"{slot}.token", token)
        write(app / "slot.token", token)
        write(app / "ca.pem", (ca / "ca.pem").read_bytes())
        write_json(app / "shared.json", dict(urls, domain_id=domain, project_id=project,
                                            slot_id=slot, ca_file="/enrollment/ca.pem",
                                            credential_file="/enrollment/slot.token"))
        # Each local guard has S=1, Q=1; each slot has one lane.
        projects.append(dict(id=project, cap=1, queue_limit=1,
                             slots=[dict(id=slot, lanes=1, queue_limit=1,
                                         credential_file=f"/enrollment/{slot}.token")]))
    admin = secrets.token_hex(32).encode("ascii")
    write(root / "coordinator" / "admin.token", admin)
    write(root / "operator" / "admin.token", admin)
    write(root / "operator" / "ca.pem", (ca / "ca.pem").read_bytes())
    write_json(root / "operator" / "observe.json", dict(domain_id=domain, observe_url=urls["observe_url"]))
    write_json(root / "coordinator" / "config.json", dict(
        schema_version=1, domain_id=domain, state_dir="/ledger",
        global_limit=1, global_queue_limit=2, projects=projects,
        admin=dict(id="operator", credential_file="/enrollment/admin.token"),
        transport=dict(
            bind_host="0.0.0.0", acquire_port=8743, observe_port=8744, settlement_port=8745,
            acquire_authorities=[f"{address}:8743"], observe_authorities=[f"{address}:8744"],
            settlement_authorities=[f"{address}:8745"],
            tls_cert_file="/enrollment/server.pem", tls_key_file="/enrollment/server.key",
        ),
    ))
    print(f"Created fresh example directory: {root}")
    print("No state has been bootstrapped; verify containment and mounts before bootstrap.")


if __name__ == "__main__":
    main()

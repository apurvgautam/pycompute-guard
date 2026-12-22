"""Create private synthetic enrollment packets for a fixed IPv4 ClusterIP."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import subprocess
import sys
from tempfile import TemporaryDirectory

if __package__:
    from . import workload
    from ..shared_compose.provision import write
else:
    # Resolve sibling examples from this trusted tree, including under python -I.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from shared_kubernetes import workload
    from shared_compose.provision import write
    del sys.path[0]


PORTS = {"acquire": 8743, "observe": 8744, "settlement": 8745}
ENROLLMENT = "/enrollment"
REPO_ROOT = Path(__file__).resolve().parents[2]


def _verify_tls(workspace: Path, address: str, *, ca_file: Path) -> None:
    """Check the chain, key pair and exact IP SAN using only in-memory TLS."""
    if not ssl.HAS_NEVER_CHECK_COMMON_NAME:
        raise ValueError("SAN-only TLS verification unavailable")
    client_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    client_context.hostname_checks_common_name = False
    client_context.load_verify_locations(cafile=ca_file)
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(workspace / "server.pem", workspace / "server.key", password="")
    to_client = ssl.MemoryBIO()
    to_server = ssl.MemoryBIO()
    client = client_context.wrap_bio(to_client, to_server, server_hostname=address)
    server = server_context.wrap_bio(to_server, to_client, server_side=True)
    for _ in range(8):
        complete = True
        for connection in (client, server):
            try:
                connection.do_handshake()
            except (ssl.SSLWantReadError, ssl.SSLWantWriteError):
                complete = False
        if complete:
            break
    else:
        raise ValueError("Synthetic certificate handshake exceeded its bound")
    peer = client.getpeercert()
    if not peer or peer.get("subjectAltName") != (("IP Address", address),):
        raise ValueError("Require exactly the selected ClusterIP in the leaf SAN")


def _tls_files(workspace: Path, address: str) -> dict[str, bytes]:
    executable = shutil.which("openssl")
    if executable is None:
        raise ValueError("Require an OpenSSL executable")

    def openssl(*args: str) -> None:
        subprocess.run(
            [executable, *args], cwd=workspace, check=True, timeout=15, umask=0o077,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, env={"LC_ALL": "C"},
        )

    write(workspace / "req.cnf", b"[req]\ndistinguished_name=dn\n[dn]\n")
    write(workspace / "leaf.ext", (
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        f"subjectAltName=IP:{address}\n"
    ).encode("ascii"))
    openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-config", "req.cnf", "-subj", "/CN=Synthetic Kubernetes CA", "-days", "2",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", "req.cnf",
            "-subj", "/CN=Synthetic Kubernetes Coordinator", "-keyout", "server.key", "-out", "server.csr")
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-set_serial", "1", "-days", "2", "-extfile", "leaf.ext", "-out", "server.pem")
    (workspace / "ca.key").unlink()
    _verify_tls(workspace, address, ca_file=workspace / "ca.pem")
    return {name: (workspace / name).read_bytes() for name in ("ca.pem", "server.pem", "server.key")}


def _config(data: object) -> bytes:
    return (json.dumps(data, indent=2) + "\n").encode("ascii")


def _role_files(address: str, tls: dict[str, bytes]) -> dict[str, dict[str, bytes]]:
    domain = secrets.token_hex(16)
    tokens = tuple(secrets.token_hex(32).encode("ascii") for _ in range(3))
    if len(set(tokens)) != len(tokens):
        raise ValueError("Require independent synthetic credentials")
    slot_a, slot_b, admin = tokens
    urls = {f"{name}_url": f"https://{address}:{port}" for name, port in PORTS.items()}
    transport = {
        "bind_host": "0.0.0.0",
        "tls_cert_file": f"{ENROLLMENT}/server.pem",
        "tls_key_file": f"{ENROLLMENT}/server.key",
    }
    for name, port in PORTS.items():
        transport[f"{name}_port"] = port
        transport[f"{name}_authorities"] = [f"{address}:{port}"]
    projects = []
    roles = {role: {} for role in workload.FILES}
    roles["operator"] = {
        "admin.token": admin,
        "ca.pem": tls["ca.pem"],
        "observe.json": _config({"domain_id": domain, "observe_url": urls["observe_url"]}),
    }
    server = {"admin.token": admin, "server.pem": tls["server.pem"], "server.key": tls["server.key"]}
    for letter, token in (("a", slot_a), ("b", slot_b)):
        project, slot = f"project-{letter}", f"slot-{letter}"
        server[f"{slot}.token"] = token
        roles[f"app-{letter}"] = {
            "slot.token": token,
            "ca.pem": tls["ca.pem"],
            "shared.json": _config(dict(
                urls, domain_id=domain, project_id=project, slot_id=slot,
                ca_file=f"{ENROLLMENT}/ca.pem", credential_file=f"{ENROLLMENT}/slot.token",
            )),
        }
        projects.append({
            "id": project, "cap": 1, "queue_limit": 1,
            "slots": [{"id": slot, "lanes": 1, "queue_limit": 1,
                       "credential_file": f"{ENROLLMENT}/{slot}.token"}],
        })
    server["config.json"] = _config({
        "schema_version": 1, "domain_id": domain, "state_dir": "/ledger",
        "global_limit": 1, "global_queue_limit": 2, "projects": projects,
        "admin": {"id": "operator", "credential_file": f"{ENROLLMENT}/admin.token"},
        "transport": transport,
    })
    roles["bootstrap"] = roles["coordinator"] = server
    return roles


def provision(root: Path, cluster_ip: str, service_cidr: str = workload.SERVICE_CIDR) -> None:
    address = workload.service_ip(cluster_ip, service_cidr)
    root = workload.absolute_path(str(root))
    uid = os.geteuid()
    if uid == 0 or root == Path("/") or root.is_relative_to(REPO_ROOT):
        raise ValueError("Require a non-root caller and new directory outside the source tree")
    with workload.open_directory(root.parent, excluded=REPO_ROOT.stat()) as parent_fd:
        parent = os.fstat(parent_fd)
        if parent.st_uid != uid or parent.st_mode & 0o022:
            raise ValueError("Require a protected, caller-owned output parent")
        try:
            os.stat(root.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise ValueError("Enrollment output directory already exists")
        with TemporaryDirectory(prefix=".pcg-kube-", dir=root.parent) as temp:
            workspace = Path(temp)
            output = workspace / "packets"
            output.mkdir(mode=0o700)
            for role, files in _role_files(address, _tls_files(workspace, address)).items():
                write(output / f"{role}.json", workload.encode_packet(role, files))
            with workload.open_directory(workspace) as workspace_fd:
                workload.publish_directory(workspace_fd, output.name, parent_fd, root.name)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=workload.absolute_path, help="new absolute output directory outside the source tree")
    parser.add_argument("--cluster-ip", required=True, help="canonical numeric coordinator ClusterIP")
    parser.add_argument("--service-cidr", default=workload.SERVICE_CIDR, help="frozen Service CIDR")
    args = parser.parse_args()
    try:
        provision(args.directory, args.cluster_ip, args.service_cidr)
    except (AttributeError, OSError, ValueError, subprocess.SubprocessError, KeyboardInterrupt):
        print("Fixture provisioning refused or failed. Check the ClusterIP, protected paths and OpenSSL.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Fresh synthetic hybrid enrollment. The caller verifies the private bridge first."""
from __future__ import annotations

import ipaddress
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess
import sys


_PRIVATE = tuple(map(ipaddress.IPv4Network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))


def require_native_linux() -> None:
    """Reject known unsupported hosts before inspecting fixture paths or Docker."""
    if sys.platform != "linux":
        raise RuntimeError("Require native Linux; non-Linux and WSL are unsupported")
    try:
        kernel = os.uname()
    except OSError:
        raise RuntimeError("Cannot verify native Linux kernel") from None
    if ("microsoft" in kernel.release.lower() or "microsoft" in kernel.version.lower()
            or "wsl" in kernel.release.lower() or "wsl" in kernel.version.lower()
            or "WSL_INTEROP" in os.environ or "WSL_DISTRO_NAME" in os.environ):
        raise RuntimeError("Require native Linux; non-Linux and WSL are unsupported")


def bridge_values(subnet: str, gateway: str) -> tuple[str, str]:
    network = ipaddress.IPv4Network(subnet)
    address = ipaddress.IPv4Address(gateway)
    if (str(network) != subnet or str(address) != gateway
            or not any(network.subnet_of(private) for private in _PRIVATE)
            or not 24 <= network.prefixlen <= 29
            or address not in network or address in (network.network_address, network.broadcast_address)):
        raise ValueError("Choose a canonical small RFC1918 subnet and usable gateway")
    return str(network), str(address)


def check_directory(root: Path) -> None:
    require_native_linux()
    if (os.geteuid() == 0 or not root.is_absolute() or root != root.resolve()
            or any(char in str(root) for char in (",", "\n", "\r", '"'))):
        raise ValueError("Require non-root receiver and a canonical absolute path")
    if root.exists() or root.is_symlink():
        raise ValueError("Require a new directory, not an existing fixture")
    if root.is_relative_to(Path(__file__).resolve().parents[2]):
        raise ValueError("Keep generated files outside the checkout")
    for path in (*reversed(root.parent.parents), root.parent):
        info = path.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or info.st_mode & 0o022):
            raise ValueError("Require protected path ancestors")
    if root.parent.stat().st_uid != os.geteuid():
        raise ValueError("Require receiver-owned parent")


def write(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data)
    path.chmod(0o600)


def write_json(path: Path, value: object) -> None:
    write(path, (json.dumps(value, indent=2) + "\n").encode("ascii"))


def provision(root: Path, subnet: str, gateway: str, ports: tuple[int, int, int]) -> None:
    require_native_linux()
    _, gateway = bridge_values(subnet, gateway)
    if len(set(ports)) != 3 or any(not 1024 <= p <= 65535 for p in ports):
        raise ValueError("Require three distinct unprivileged ports")
    check_directory(root)
    os.umask(0o077)
    root.mkdir(mode=0o700)
    coordinator = root / "coordinator"
    ca = root / "offline-ca"
    for target in (coordinator, ca, root / "state", root / "native", root / "container", root / "operator"):
        target.mkdir(mode=0o700)

    def openssl(*args: str) -> None:
        subprocess.run(["openssl", *args], cwd=ca, stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=30)

    write(ca / "req.cnf", b"[req]\ndistinguished_name=dn\n[dn]\n")
    openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-config", "req.cnf",
            "-subj", "/CN=Synthetic Hybrid CA", "-days", "2",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", "req.cnf",
            "-subj", "/CN=Synthetic Hybrid Coordinator", "-keyout", "server.key", "-out", "server.csr")
    write(ca / "leaf.ext",
          ("basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
           f"extendedKeyUsage=serverAuth\nsubjectAltName=IP:{gateway}\n").encode("ascii"))
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-set_serial", "1", "-days", "2", "-extfile", "leaf.ext", "-out", "server.pem")
    for filename in ("server.pem", "server.key"):
        write(coordinator / filename, (ca / filename).read_bytes())
        (ca / filename).unlink()
    (ca / "ca.key").unlink()  # fixture CA never needed by a service; not secure erasure

    domain = secrets.token_hex(16)
    urls = {f"{key}_url": f"https://{gateway}:{port}"
            for key, port in zip(("acquire", "observe", "settlement"), ports)}
    projects = []
    for role in ("native", "container"):
        app = root / role
        receiver = app if role == "native" else Path("/enrollment")
        project, slot = f"project-{role}", f"slot-{role}"
        credential_file = coordinator / f"{slot}.token"
        token = secrets.token_hex(32).encode("ascii")
        write(credential_file, token)
        write(app / "slot.token", token)
        write(app / "ca.pem", (ca / "ca.pem").read_bytes())
        write_json(app / "shared.json", dict(urls, domain_id=domain, project_id=project, slot_id=slot,
                                          ca_file=str(receiver / "ca.pem"),
                                          credential_file=str(receiver / "slot.token")))
        projects.append(dict(id=project, cap=1, queue_limit=1, slots=[
            dict(id=slot, lanes=1, queue_limit=1, credential_file=str(credential_file))]))
    admin = secrets.token_hex(32).encode("ascii")
    write(coordinator / "admin.token", admin)
    write(root / "operator" / "admin.token", admin)
    write(root / "operator" / "ca.pem", (ca / "ca.pem").read_bytes())
    write_json(root / "operator" / "observe.json", dict(domain_id=domain, observe_url=urls["observe_url"]))
    transport = dict(bind_host=gateway, tls_cert_file=str(coordinator / "server.pem"),
                     tls_key_file=str(coordinator / "server.key"))
    for name, port in zip(("acquire", "observe", "settlement"), ports):
        transport[f"{name}_port"] = port
        transport[f"{name}_authorities"] = [f"{gateway}:{port}"]
    write_json(coordinator / "config.json", dict(
        schema_version=1, domain_id=domain, state_dir=str(root / "state"),
        global_limit=1, global_queue_limit=2, projects=projects,
        admin=dict(id="operator", credential_file=str(coordinator / "admin.token")),
        transport=transport,
    ))

"""Create only a fresh, synthetic native demo domain (Linux, trusted single UID)."""

import argparse
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess
import sys


def _write(path: Path, content: str) -> None:
    # The enclosing directories and umask are private. Never overwrite files.
    with path.open("x", encoding="ascii") as stream:
        stream.write(content)


def _json(path: Path, document: dict) -> None:
    _write(path, json.dumps(document, indent=2) + "\n")


def _openssl(*args: str) -> None:
    subprocess.run(
        ["openssl", *args], check=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        timeout=30,
    )


def _parent_is_protected(parent: Path) -> bool:
    # No symlink components or untrusted writable ancestors (including /tmp).
    # This is a synthetic fixture under the trusted operator's control, not
    # a substitute for the library's descriptor-based receiving-side checks.
    for path in (*reversed(parent.parents), parent):
        info = path.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or info.st_mode & 0o022):
            return False
    return True


def provision(directory: Path, global_slots: int, ports: tuple[int, int, int]) -> None:
    if sys.platform != "linux" or os.geteuid() == 0:
        raise ValueError("Run as a non-root Linux user")
    if not 1 <= global_slots <= 16384 or len(set(ports)) != 3 or any(
        not 1024 <= port <= 65535 for port in ports
    ):
        raise ValueError("Invalid slot limit or ports")
    if not directory.is_absolute() or ".." in directory.parts:
        raise ValueError("Supply a new absolute directory")
    if not _parent_is_protected(directory.parent):
        raise ValueError("Use a protected parent directory, not /tmp")
    os.umask(0o077)
    directory.mkdir(mode=0o700)  # exclusive, never reuse existing state
    server, operator = (directory / part for part in ("server", "operator"))
    for target in (server, operator, server / "state", directory / "app-a", directory / "app-b"):
        target.mkdir(mode=0o700)
    ca_key, ca = operator / "ca.key", operator / "ca.pem"
    server_key, server_cert = server / "tls.key", server / "tls.pem"
    csr, extensions = server / "tls.csr", operator / "server-extensions.cnf"
    _write(extensions, "basicConstraints=critical,CA:FALSE\n"
           "keyUsage=critical,digitalSignature,keyEncipherment\n"
           "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n")
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
             "-days", "2", "-subj", "/CN=pycompute-guard synthetic demo CA",
             "-addext", "basicConstraints=critical,CA:TRUE",
             "-addext", "keyUsage=critical,keyCertSign,cRLSign",
             "-keyout", str(ca_key), "-out", str(ca))
    _openssl("req", "-new", "-newkey", "rsa:2048", "-nodes",
             "-subj", "/CN=pycompute-guard synthetic demo server",
             "-keyout", str(server_key), "-out", str(csr))
    _openssl("x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key),
             "-CAcreateserial", "-days", "2", "-sha256", "-extfile", str(extensions),
             "-out", str(server_cert))
    # OpenSSL's outputs also inherit the restrictive umask.
    domain = secrets.token_hex(16)
    _write(operator / "domain-id", domain + "\n")
    transport = {"bind_host": "127.0.0.1", "tls_cert_file": str(server_cert),
                 "tls_key_file": str(server_key)}
    urls = {}
    for name, port in zip(("acquire", "observe", "settlement"), ports):
        authority = f"127.0.0.1:{port}"
        transport[f"{name}_port"] = port
        transport[f"{name}_authorities"] = [authority]
        urls[f"{name}_url"] = f"https://{authority}"
    projects = []
    for label in ("a", "b"):
        project_id, slot_id = f"project-{label}", f"slot-{label}"
        app = directory / f"app-{label}"
        # Separate credentials per enrollment; one protected copy on each
        # receiving side, not a shared credential path or hard link.
        credential = secrets.token_hex(32) + "\n"
        _write(server / f"{slot_id}.token", credential)
        _write(app / "credential", credential)
        _write(app / "ca.pem", ca.read_text(encoding="ascii"))
        _json(app / "shared.json", {**urls, "domain_id": domain,
                                  "project_id": project_id, "slot_id": slot_id,
                                  "ca_file": str(app / "ca.pem"),
                                  "credential_file": str(app / "credential")})
        projects.append({"id": project_id, "cap": 1, "queue_limit": 1, "slots": [
            {"id": slot_id, "lanes": 1, "queue_limit": 1,
             "credential_file": str(server / f"{slot_id}.token")}
        ]})
    admin = secrets.token_hex(32) + "\n"
    _write(server / "admin.token", admin)
    _write(operator / "credential", admin)
    _json(server / "config.json", {
        "schema_version": 1, "domain_id": domain, "state_dir": str(server / "state"),
        "global_limit": global_slots, "global_queue_limit": 2,
        "projects": projects, "admin": {"id": "operator",
                                      "credential_file": str(server / "admin.token")},
        "transport": transport,
    })


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path,
                        help="New absolute directory under a protected existing parent")
    parser.add_argument("--global-slots", required=True, type=int,
                        help="Explicit operator-selected shared admission budget")
    parser.add_argument("--ports", type=int, nargs=3, default=(8743, 8744, 8745),
                        metavar=("ACQUIRE", "OBSERVE", "SETTLEMENT"))
    args = parser.parse_args()
    try:
        provision(args.directory, args.global_slots, tuple(args.ports))
    except (OSError, ValueError, subprocess.SubprocessError):
        print("Provisioning refused or failed; any created files are retained. "
              "Use a new protected directory and verify prerequisites.", file=sys.stderr)
        return 1
    print("Synthetic demo files created. No state bootstrap or service start performed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Convenience wrapper for the authenticated public CLI's read-only commands."""
import json
import os
from pathlib import Path
import sys

if len(sys.argv) != 2 or sys.argv[1] not in ("status", "projects"):
    sys.exit("use status or projects")
config = json.loads(Path("/enrollment/observe.json").read_text())
args = ["pycompute-guard", "coordinator", sys.argv[1],
        "--observe-url", config["observe_url"], "--domain-id", config["domain_id"],
        "--ca-file", "/enrollment/ca.pem", "--credential-file", "/enrollment/admin.token", "--json"]
os.execvp(args[0], args)

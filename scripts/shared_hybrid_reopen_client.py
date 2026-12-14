"""Public guard client for the documented native-coordinator hybrid topology."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sys

from pycompute_guard import SharedConfig

if __package__:
    from .shared_compose_reopen_client import reopen
    from .shared_dns_witness import require
else:
    from shared_compose_reopen_client import reopen
    from shared_dns_witness import require


async def client(config_file: Path, root: Path, label: str, role: str, gateway: str, ports: list[str]) -> None:
    config = SharedConfig(**json.loads(config_file.read_text()))
    require(label in {'native', 'container'}, 'Unexpected hybrid client placement')
    require(config.project_id == f'project-{label}' and config.slot_id == f'slot-{label}',
            'Unexpected hybrid fixture enrollment')
    require((config.acquire_url, config.observe_url, config.settlement_url) ==
            tuple(f'https://{gateway}:{port}' for port in ports), 'Expected exact private numeric origins')
    await reopen(config, root, role)


if __name__ == '__main__':
    config, scratch, label, role, gateway, *ports = sys.argv[1:]
    asyncio.run(client(Path(config), Path(scratch), label, role, gateway, ports))

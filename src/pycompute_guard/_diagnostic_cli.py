"""Render the version 1 CLI result envelope and bounded recommendation fields."""
from __future__ import annotations

from collections.abc import Mapping
import json


def emit_json(command: str, result: object, error: str | None) -> None:
    print(json.dumps({
        "schema_version": 1, "command": command,
        "status": "ok" if error is None else "error",
        "result": result, "error": None if error is None else {"code": error},
    }, allow_nan=False))


def _human_value(value: object) -> str:
    return "unknown" if value is None else str(value)


def emit_human_result(result: Mapping[str, object]) -> None:
    for name, value in result.items():
        if isinstance(value, Mapping):
            for key, item in value.items():
                print(f"{name}.{key}: {_human_value(item)}")
        elif isinstance(value, list):
            print(f"{name}: {', '.join(map(str, value)) if value else 'none'}")
        else:
            print(f"{name}: {_human_value(value)}")

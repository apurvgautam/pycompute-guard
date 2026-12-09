"""Bounded, benchmark-only collection of the private shared owner trace."""
from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from benchmarks.guard_trace import CAPACITY, DRAIN_INTERVAL
from pycompute_guard._shared_trace import _SHARED_CLIENT_TRACE_SCHEMA_VERSION, _SharedClientEvent, _SharedClientTrace

RAW = "shared-client-trace.jsonl"
METADATA = "shared-client-trace-metadata.json"


def settings() -> dict[str, Any]:
    return {
        "schema_version": _SHARED_CLIENT_TRACE_SCHEMA_VERSION,
        "capacity": CAPACITY,
        "drain_interval_seconds": DRAIN_INTERVAL,
        "enabled_modes": [5, 6],
        "max_detached_batches": 1,
        "clock": "server asyncio owner loop.time() seconds",
        "request_id_encoding": "warmup index; measurement index + 2**62",
        "rpc_send_boundary": "entry to accounted library send, not on-wire transmission",
        "rpc_receipt_boundary": "completed response validation, not owner application",
        "cross_process_clock_comparison": False,
    }


def _write_batch(path: Path, batch: list[_SharedClientEvent]) -> None:
    # The typed trace contains synthetic IDs and fixed categories only. Do
    # not serialize registration replies, config, identity objects or RPCs.
    with path.open("a", encoding="utf-8") as stream:
        for observation in batch:
            stream.write(json.dumps(asdict(observation), allow_nan=False) + "\n")


class Collector:
    """At most one owner buffer and one detached, off-loop write batch.

    A slow writer may overflow the trace (evidence becomes invalid); do not
    accumulate writer tasks or block the admission owner waiting on disk.
    """
    def __init__(self, output: Path, capacity: int = CAPACITY) -> None:
        self.trace = _SharedClientTrace(capacity)
        self.output = output
        self.capacity = capacity
        self.written = 0
        self.batches = 0
        self.stopping = asyncio.Event()
        self.task = asyncio.create_task(self._collect())

    async def _metadata(self, finalized: bool) -> None:
        record = {
            **settings(), "capacity": self.capacity,
            "collection_finalized": finalized,
            "written_events": self.written, "batches": self.batches,
            "dropped": self.trace.dropped,
        }

        def persist() -> None:
            # A partial replacement must not masquerade as final evidence.
            path = self.output / METADATA
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps(record, indent=2, allow_nan=False) + "\n", encoding="utf-8")
            temporary.replace(path)

        await asyncio.to_thread(persist)

    async def _drain(self) -> None:
        batch = self.trace.drain()
        if batch:
            await asyncio.to_thread(_write_batch, self.output / RAW, batch)
            self.written += len(batch)
            self.batches += 1

    async def _collect(self) -> None:
        await self._metadata(False)
        await asyncio.to_thread((self.output / RAW).touch)
        while not self.stopping.is_set():
            try:
                await asyncio.wait_for(self.stopping.wait(), DRAIN_INTERVAL)
            except TimeoutError:
                await self._drain()
        await self._drain()

    async def finish(self) -> None:
        self.stopping.set()
        finalized = False
        try:
            await self.task
            finalized = True
        finally:
            # A failure during collection leaves explicit non-finalized
            # evidence, even if some events were already persisted.
            await self._metadata(finalized)

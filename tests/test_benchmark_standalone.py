"""Standalone fixed-work and cold-start evidence contracts, never performance gates."""
import asyncio
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from benchmarks import calibrate as c, inputs, standalone as s


def test_balanced_order_and_reported_sample_sizes():
    trials = s.balanced_trials(3457, 5, 10)
    assert len(trials) == 30
    assert trials == s.balanced_trials(3457, 5, 10)
    assert len({row["trial"] for row in trials}) == 30
    assert Counter((row["kind"], row["mode"]) for row in trials) == {
        ("warm", "direct"): 5, ("warm", "protected"): 5,
        ("cold", "direct"): 10, ("cold", "protected"): 10,
    }
    assert all({a["mode"], b["mode"]} == set(s.MODES) and
               (a["kind"], a["repetition"]) == (b["kind"], b["repetition"])
               for a, b in zip(trials[::2], trials[1::2]))
    assert sum(row["mode"] == "direct" and row["kind"] == "warm" for row in trials[::2]) == 3
    assert sum(row["mode"] == "direct" and row["kind"] == "cold" for row in trials[::2]) == 5
    assert s.distribution([12]) == {"samples": 1, "p50_ns": None, "p95_ns": None, "p99_ns": None}
    assert s.distribution(list(range(1, 101))) == {
        "samples": 100, "p50_ns": 50, "p95_ns": 95, "p99_ns": 99,
    }


def test_invalid_checksum_is_retained(tmp_path, monkeypatch):
    class FakePool:
        def shutdown(self, *, wait, cancel_futures):
            assert wait and not cancel_futures

    monkeypatch.setattr(c, "pool", lambda slots: FakePool())

    async def run():
        async def bad_result(*args):
            return c.Observation(os.getpid(), 0, 1, 1, -1)

        monkeypatch.setattr(asyncio.get_running_loop(), "run_in_executor", bad_result)
        plan = {"slots": 1, "queue": 2, "profile": "primary", "order": ["short", "long"],
                "inputs": {"primary": c.spec("primary", 10).__dict__}}
        return await s.trial(plan, {"kind": "cold", "mode": "direct"}, tmp_path)

    result = asyncio.run(run())
    assert not result["valid"] and result["close_confirmed"]
    assert result["submitted"] == result["terminal"] == 1
    assert result["correct"] == 0 and result["first_correct_ns"] is None
    assert "checksum mismatch" in result["invalid_reasons"][0]
    raw = list(inputs.rows(tmp_path / "calls.jsonl"))
    assert [row["event"] for row in raw] == ["submit", "complete"]
    assert raw[1]["observation"]["checksum"] == -1


@pytest.mark.skipif(os.name != "posix", reason="standalone candidate supervises POSIX sessions")
def test_real_matched_smoke_and_cold_start_observations(tmp_path):
    frozen_dir = tmp_path / "workload"
    assert c.workload_stage(frozen_dir, True, 3457)
    frozen = frozen_dir / "workloads.json"
    command = [sys.executable, "-m", "benchmarks.standalone", "--workloads", str(frozen),
               "--profile", "mixed", "--slots", "1", "--smoke"]
    only_plan = tmp_path / "plan"
    subprocess.run([*command, "--output", str(only_plan)], check=True, timeout=15)
    assert not inputs.read_json(only_plan / "results.json")["executed"]
    assert not list(only_plan.glob("warm-*"))
    for output in (tmp_path / "run",):
        subprocess.run([*command, "--output", str(output), "--execute"], check=True, timeout=45)
        plan = inputs.read_json(output / "plan.json")
        result = inputs.read_json(output / "results.json")
        assert plan["reference_certified"] is False and plan["smoke"] is True
        assert plan["queue_timeout"] is None and plan["response_timeout"] is None
        assert result["valid"] and result["executed"] and len(result["trials"]) == 6
        assert result["plan_sha256"] == c.sha(output / "plan.json")
        for row in result["trials"]:
            summary = row["summary"]
            assert summary["close_confirmed"] and row["process_group_gone_observed"]
            assert not row["external_cleanup_attempted"]
            assert row["valid"] and summary["valid"]
            assert summary["start_ns"] <= summary["ready_ns"] <= summary["first_correct_ns"] <= summary["close_end_ns"]
            assert summary["peak_outstanding"] == 1
            pending = {}
            completed = Counter()
            for call in inputs.rows(output / row["trial"] / "calls.jsonl"):
                key = (call["phase"], call["id"])
                expected = plan["inputs"][call["class"]]["expected"]
                if call["event"] == "submit":
                    assert key not in pending
                    pending[key] = call
                else:
                    assert key in pending
                    assert pending.pop(key)["expected"] == expected
                    assert call["observation"]["checksum"] == expected
                    assert call["invalid_reason"] is None
                    completed[call["phase"]] += 1
                assert len(pending) <= plan["outstanding_cap"]
            assert not pending
            if row["kind"] == "warm":
                assert completed == {"warmup": plan["warmup_calls"], "measure": plan["measurement_calls"]}
                assert set(summary["per_class"]) == {"short", "long"}
                assert summary["latency"]["samples"] == plan["measurement_calls"]
            else:
                assert completed == {"cold": 1}
        assert result["analysis"]["paired_comparison_available"]
        assert len(result["analysis"]["cold_by_mode"]["direct"]["readiness_elapsed_ns"]["samples"]) == 2
        inputs.verify_index(output)
        inputs.verify_index(output / "frozen-workload")
    # Tamper with a previously frozen workload; preserve an invalid result.
    frozen.write_text("{}")
    invalid = tmp_path / "invalid"
    run = subprocess.run([*command, "--output", str(invalid), "--execute"], timeout=15)
    assert run.returncode != 0
    failure = inputs.read_json(invalid / "results.json")
    assert not failure["valid"] and failure["trials"] == []
    inputs.verify_index(invalid)


def test_stats_withhold_partial_pairs():
    assert s.aggregate([], {"trials": [{"mode": "direct"}]}) == {"paired_comparison_available": False}

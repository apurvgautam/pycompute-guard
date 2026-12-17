"""Preregister telemetry pairs, admit reconciled evidence, and reduce overhead."""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
import hashlib
import math
import random
from statistics import median
from typing import Any

from benchmarks import matrix, run, shared_load
from benchmarks.telemetry_scrape import validate_schedule

MIN_OFFERED = 1000
_COMPUTE_FAILURES = {"overload_rejection", "queue_timeout", "response_timeout", "client_timeout"}


@dataclass(frozen=True)
class PairPlan:
    arrival_seed: int
    order: tuple[str, str]


@dataclass(frozen=True)
class Trial:
    correct_compute: int
    measurement_seconds: float
    compute_p95_ms: float
    light_p95_ms: float
    process_set_cpu_seconds: float
    process_set_peak_bytes: int
    offered_compute: int = 0
    offered_light: int = 0
    correct_light: int = 0
    light_p99_ms: float = 0
    evidence_reconciled: bool = False
    profile: str = ""
    variant: str = ""
    trace_sha256: str = ""


def reconcile_trial(
    trace: Iterable[run.Arrival], requests: Iterable[dict[str, Any]], *, driver: dict[str, Any],
    profile: str, variant: str, window_ns: tuple[int, int], warmup_seconds: int,
    scrapes: Mapping[str, Iterable[dict[str, object]]], process_set_cpu_seconds: float, process_set_peak_bytes: int,
    safety_verified: bool, drain_verified: bool, process_set_verified: bool,
) -> Trial:
    """Check raw client/scrape evidence and require independent safety, drain and resource checks."""
    if not all(check is True for check in (safety_verified, drain_verified, process_set_verified)):
        raise ValueError("Safety, drain, and process-set evidence must be independently reconciled")
    if profile not in {"standalone", "shared"} or variant not in {"enabled", "disabled"}:
        raise ValueError("Unknown telemetry profile or variant")
    origin_ns, end_ns = window_ns
    origin, end = origin_ns / 1_000_000_000, end_ns / 1_000_000_000
    measurement_start = origin + warmup_seconds
    duration = (end_ns - origin_ns) / 1_000_000_000 - warmup_seconds
    if (duration < 180 or warmup_seconds != 60 or driver["invalid_reasons"] != []
            or driver["safety_credit_unresolved_at_client_end"] != 0
            or profile == "shared" and driver.get("valid_client_observation") is not True
            or any(abs(driver[key] - stamp) > run.CLOCK_TOLERANCE or not math.isfinite(driver[key])
                   for key, stamp in (("origin_monotonic", origin), ("measurement_start", measurement_start),
                                      ("measurement_end", end)))):
        raise ValueError("Invalid client health or measurement window evidence")
    roles = ({"app": "standalone"} if profile == "standalone" else
             {**dict.fromkeys(shared_load.PROJECTS, "shared"), "coordinator": "coordinator"})
    if set(scrapes) != (set(roles) if variant == "enabled" else set()):
        raise ValueError("Missing or unexpected telemetry registry evidence")
    for registry, rows in scrapes.items():
        validate_schedule(rows, role=roles[registry], origin_ns=origin_ns, end_ns=end_ns)

    arrivals = list(trace)
    metadata_for = asdict if profile == "shared" else run.arrival_record
    frozen_rows = [metadata_for(arrival) for arrival in arrivals]
    expected = {arrival.id: (arrival, metadata) for arrival, metadata in zip(arrivals, frozen_rows, strict=True)}
    samples: dict[tuple[str, str], list[float]] = {
        (phase, kind): [] for phase in ("warmup", "measure") for kind in ("compute", "light")
    }
    offered: Counter[tuple[str, str]] = Counter()
    missed: Counter[tuple[str, str]] = Counter()
    if not arrivals or len(expected) != len(arrivals):
        raise ValueError("Invalid frozen arrival identities")
    for row in requests:
        frozen = expected.pop(row.get("id"), None)
        if frozen is None:
            raise ValueError("Unexpected or duplicate client request record")
        arrival, metadata = frozen
        lane = (arrival.phase, arrival.kind)
        if (any(row.get(key) != value for key, value in metadata.items()) or arrival.abandon_after is not None
                or lane not in samples
                or arrival.kind == "compute" and arrival.workload_class != "primary"):
            raise ValueError("Client request does not match the frozen healthy primary trace")
        planned, sent, terminal = (row[key] for key in ("planned_monotonic", "actual_send_monotonic", "terminal_monotonic"))
        if (any(type(value) not in (int, float) or not math.isfinite(value) for value in (planned, sent, terminal))
                or not origin <= planned <= sent <= terminal or sent >= end
                or abs(planned - (origin + arrival.offset)) > run.CLOCK_TOLERANCE
                or (planned >= measurement_start) != (arrival.phase == "measure")):
            raise ValueError("Invalid, unsent or out-of-window client request")
        outcome, status = row["outcome"], row["status"]
        if outcome == "correct_success":
            if (status != 200 or terminal >= sent + shared_load.DEADLINE
                    or profile == "shared" and arrival.kind == "compute" and row["observed_checksum"] != arrival.expected):
                raise ValueError("Invalid successful client latency sample")
        elif (arrival.kind != "compute" or outcome not in _COMPUTE_FAILURES
              or status != (None if outcome == "client_timeout" else 503)):
            raise ValueError("Unexpected response or unhealthy light endpoint")
        offered[lane] += 1
        missed[lane] += sent - planned > shared_load.MISS_SECONDS
        if outcome == "correct_success":
            samples[lane].append((terminal - sent) * 1000)
    measure_compute, measure_light = ("measure", "compute"), ("measure", "light")
    if expected or min(offered[measure_compute], offered[measure_light]) < MIN_OFFERED:
        raise ValueError("Incomplete client ledger or fewer than 1000 offered requests per class")
    if any(missed[lane] * 100 > offered[lane] for lane in samples):
        raise ValueError("Generator missed more than one percent of planned sends at 10 ms")
    warm_compute, warm_light = ("warmup", "compute"), ("warmup", "light")
    warmup_light = run.distribution(samples[warm_light])
    if (not _healthy_compute(len(samples[warm_compute]), offered[warm_compute])
            or not _healthy_light(warmup_light["n"], offered[warm_light], warmup_light["p95"], warmup_light["p99"])):
        raise ValueError("Unhealthy or missing warm-up workload")
    compute = run.distribution(samples[measure_compute])
    light = run.distribution(samples[measure_light])
    trial = Trial(compute["n"], duration, compute["p95"], light["p95"], process_set_cpu_seconds, process_set_peak_bytes,
                  offered[measure_compute], offered[measure_light], light["n"], light["p99"], True,
                  profile, variant, hashlib.sha256(matrix.json_bytes(frozen_rows)).hexdigest())
    if not _valid(trial):
        raise ValueError("Insufficient successful samples, unhealthy workload, or invalid resource observations")
    return trial


def balanced_pairs(seed: int) -> tuple[PairPlan, ...]:
    order = [("enabled", "disabled"), ("disabled", "enabled")] * 2
    rng = random.Random(f"p4-observability:{seed}")
    order.append(rng.choice(order))
    rng.shuffle(order)
    seeds = rng.sample(range(2**48), k=len(order))
    return tuple(PairPlan(arrival_seed, variants) for arrival_seed, variants in zip(seeds, order, strict=True))


def _healthy_compute(correct: int, offered: int) -> bool:
    return 0 < offered and correct <= offered and correct * 100 >= offered * 99


def _healthy_light(correct: int, offered: int, p95: float, p99: float) -> bool:
    return 0 < offered == correct and 0 < p95 <= 100 and p95 <= p99 <= 250


def _valid(trial: Trial) -> bool:
    return (
        trial.evidence_reconciled is True
        and all(type(count) is int for count in (trial.offered_compute, trial.offered_light,
                                                 trial.correct_compute, trial.correct_light))
        and min(trial.offered_compute, trial.offered_light) >= MIN_OFFERED
        and _healthy_compute(trial.correct_compute, trial.offered_compute)
        and type(trial.process_set_peak_bytes) is int and trial.process_set_peak_bytes > 0
        and all(
            type(value) in (int, float) and math.isfinite(value) and value > 0
            for value in (
                trial.measurement_seconds, trial.compute_p95_ms, trial.light_p95_ms,
                trial.process_set_cpu_seconds, trial.light_p99_ms,
            )
        )
        and trial.measurement_seconds >= 180
        and _healthy_light(trial.correct_light, trial.offered_light, trial.light_p95_ms, trial.light_p99_ms)
    )


def compare(pairs: list[tuple[Trial, Trial]]) -> dict[str, object]:
    """Compare five (disabled, enabled) pairs from one profile and deployment."""
    if len(pairs) != 5 or any(not (_valid(off) and _valid(on)) for off, on in pairs):
        raise ValueError("Five pairs of valid measured trials are required")
    if len({trial.measurement_seconds for pair in pairs for trial in pair}) != 1:
        raise ValueError("All trials must use the same measurement window length")
    profiles = {trial.profile for pair in pairs for trial in pair}
    if profiles not in ({"standalone"}, {"shared"}):
        raise ValueError("All pairs must use the same supported profile")
    if any((off.variant, on.variant) != ("disabled", "enabled") or not off.trace_sha256
           or off.trace_sha256 != on.trace_sha256
           or (off.offered_compute, off.offered_light) != (on.offered_compute, on.offered_light)
           for off, on in pairs):
        raise ValueError("Each pair must use disabled and enabled variants of the same frozen trace")
    if len({off.trace_sha256 for off, _ in pairs}) != len(pairs):
        raise ValueError("Each pair must use a distinct frozen trace")

    rows = []
    for off, on in pairs:
        increment = on.process_set_peak_bytes - off.process_set_peak_bytes
        allowance = max(.10 * off.process_set_peak_bytes, 16 * 1024 * 1024)
        rows.append({
            "goodput_enabled_over_disabled": on.correct_compute / off.correct_compute,
            "compute_p95_ratio": on.compute_p95_ms / off.compute_p95_ms,
            "light_p95_ratio": on.light_p95_ms / off.light_p95_ms,
            "cpu_per_correct_ratio": ((on.process_set_cpu_seconds / on.correct_compute)
                                      / (off.process_set_cpu_seconds / off.correct_compute)),
            "incremental_peak_bytes": increment,
            "allowed_incremental_peak_bytes": allowance,
            "memory_increment_fraction_of_allowance": increment / allowance,
        })
    limits = {
        "compute_p95_ratio": 1.10,
        "light_p95_ratio": 1.10,
        "cpu_per_correct_ratio": 1.10,
        "memory_increment_fraction_of_allowance": 1.0,
    }
    decisions = {}
    for key, limit in limits.items():
        values = [row[key] for row in rows]
        decisions[key] = {
            "median": median(values),
            "passing_pairs": sum(value <= limit for value in values),
            "limit": limit,
            "passed": median(values) <= limit and sum(value <= limit for value in values) >= 4
            and max(values) <= 2 * limit,
        }
    goodput = [row["goodput_enabled_over_disabled"] for row in rows]
    decisions["goodput_enabled_over_disabled"] = {
        "median": median(goodput),
        "passing_pairs": sum(value >= .95 for value in goodput),
        "shortfall_pairs": [i for i, value in enumerate(goodput, start=1) if value < .95],
        "limit": .95,
        "passed": median(goodput) >= .95,
    }
    return {
        "passing_numerical_comparison": all(decision["passed"] for decision in decisions.values()),
        "reference_certified": False,
        "pairs": rows,
        "trials": [{"disabled": asdict(off), "enabled": asdict(on)} for off, on in pairs],
        "thresholds": decisions,
    }

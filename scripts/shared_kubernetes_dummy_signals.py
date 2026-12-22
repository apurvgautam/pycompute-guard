"""Check one offline D-07 dummy handoff using independently supplied pins."""
from dataclasses import dataclass
import re


SCHEMA = "pcg-kubernetes-dummy-signals-v1"
_RUN = re.compile(r"[a-z](?:[a-z0-9-]{0,30}[a-z0-9])?")
_UID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_LABEL = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}")
_UNREADABLE = "unreadable"


@dataclass(frozen=True)
class Expected:
    run: str
    recipient_uid: str
    generation: int
    a_task: str
    a_worker: str
    b_attempt: str
    queue_timeout_ms: int
    challenge_step: int
    challenge_marker: str
    release_step: int
    release_marker: str


def _valid_pins(expected: Expected) -> bool:
    strings = (
        (_RUN, expected.run), (_UID, expected.recipient_uid),
        (_LABEL, expected.a_task), (_LABEL, expected.a_worker), (_LABEL, expected.b_attempt),
        (_LABEL, expected.challenge_marker), (_LABEL, expected.release_marker),
    )
    if any(type(value) is not str or value == _UNREADABLE or pattern.fullmatch(value) is None
           for pattern, value in strings):
        return False
    integers = (expected.generation, expected.queue_timeout_ms, expected.challenge_step, expected.release_step)
    return (all(type(value) is int for value in integers)
            and 1 <= expected.generation <= 2**63 - 1
            and 1 <= expected.queue_timeout_ms <= 30000
            and 1 <= expected.challenge_step < expected.release_step <= 2**31 - 1
            and expected.challenge_marker != expected.release_marker
            and len({expected.a_task, expected.a_worker, expected.b_attempt}) == 3)


def _sequence(expected: Expected) -> list[dict]:
    b = dict(role="B", run=expected.run, b_attempt=expected.b_attempt)
    a = dict(b, role="A", recipient_uid=expected.recipient_uid, generation=expected.generation,
             a_task=expected.a_task, a_worker=expected.a_worker, b_state="queued")

    def signal(purpose, step, marker, acknowledged_state):
        binding = dict(a, purpose=purpose, step=step, marker=marker)
        return [
            dict(binding, event="signal_issued", a_state="held"),
            dict(binding, event="signal_observed", a_state="held"),
            dict(binding, event="signal_acknowledged", a_state=acknowledged_state),
        ]

    return [
        dict(b, event="b_admitted", a_state="held", b_state="admitted"),
        dict(b, event="b_queued_observed", a_state="held", b_state="queued"),
        dict(a, event="caller_cancelled", a_state="held"),
        *signal("challenge", expected.challenge_step, expected.challenge_marker, "held"),
        *signal("release", expected.release_step, expected.release_marker, "released"),
        dict(a, event="a_completed", a_state="completed"),
        dict(b, event="b_promoted_observed", a_state="completed", b_state="promoted"),
    ]


def _is_unreadable(value: object) -> bool:
    return type(value) is str and value == _UNREADABLE


def _has_fields(value: object, fields: set[str]) -> bool:
    return (type(value) is dict and len(value) == len(fields)
            and all(type(key) is str for key in value) and value.keys() == fields)


def _reject(reason: str) -> dict[str, str | int]:
    return {"scope": "synthetic-only", "result": "unresolved", "reason": reason, "authority": 0}


def check(transcript: object, expected: Expected) -> dict[str, str | int]:
    """Check exact event fields and increasing relative integer milliseconds from 0 to 2**31 - 1."""
    if type(expected) is not Expected or not _valid_pins(expected):
        return _reject("pins")
    if _is_unreadable(transcript):
        return _reject("unreadable")
    if not _has_fields(transcript, {"schema", "events"}):
        return _reject("fields")
    schema, events = transcript["schema"], transcript["events"]
    if _is_unreadable(schema) or _is_unreadable(events):
        return _reject("unreadable")
    if type(schema) is not str or schema != SCHEMA:
        return _reject("schema")
    sequence = _sequence(expected)
    if type(events) is not list or len(events) != len(sequence):
        return _reject("events")

    previous = -1
    for event, required in zip(events, sequence):
        if _is_unreadable(event):
            return _reject("unreadable")
        if not _has_fields(event, required.keys() | {"at_ms"}):
            return _reject("fields")
        if any(_is_unreadable(value) for value in event.values()):
            return _reject("unreadable")
        at_ms = event["at_ms"]
        if type(at_ms) is not int or not previous < at_ms <= 2**31 - 1:
            return _reject("clock")
        if any(type(event[key]) is not type(value) for key, value in required.items()):
            return _reject("type")
        if any(event[key] != value for key, value in required.items()):
            return _reject("contradiction")
        previous = at_ms

    elapsed = events[-1]["at_ms"] - events[0]["at_ms"]
    if elapsed >= expected.queue_timeout_ms:
        return _reject("deadline")
    return {"scope": "synthetic-only", "result": "consistent", "elapsed_ms": elapsed, "authority": 0}

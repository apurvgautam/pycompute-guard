import asyncio
import math
from dataclasses import FrozenInstanceError
from itertools import product

import pytest

from pycompute_guard._scheduler import Record, _ClaimPhase
from pycompute_guard._shared_admission import (
    AdmissionDeadlines,
    AdmissionMode,
    admission_deadlines,
    admission_mode,
    check_admission,
    claim_wait_ms,
)
from pycompute_guard.errors import (
    ConfigurationError,
    OverloadedError,
    QueueTimeoutError,
    ResponseTimeoutError,
)


def _record(deadlines: AdmissionDeadlines) -> Record:
    return Record(abs, (1,), {}, asyncio.get_running_loop().create_future(),
                  deadlines.queue_deadline, deadlines.response_deadline,
                  queue_nowait=deadlines.queue_nowait)


@pytest.mark.asyncio
async def test_capacity_and_initial_deadline_precedence_matrix():
    # Vary actual W/A overlap (already claimed W entries) as well as totals.
    # Deliberately include an older eligible unclaimed entry with a free pair:
    # even with such a supplied snapshot the new arrival cannot bypass it.
    cases = 0
    for slots, lanes, capacity in product(range(1, 4), range(1, 4), range(4)):
        for active, waiting in product(range(min(slots, lanes) + 1), range(capacity + 1)):
            for preclaimed in range(min(active, waiting) + 1):
                for queue_timeout, response_timeout in product((0, .125, None), repeat=2):
                    deadlines = admission_deadlines(1., queue_timeout, response_timeout)
                    record = _record(deadlines)
                    before = vars(record).copy()
                    older = waiting > preclaimed
                    pair = active + 1 <= slots and active + 1 <= lanes and not older
                    room = waiting + 1 <= capacity

                    def consider():
                        mode = admission_mode(
                            waiting=waiting, queue_capacity=capacity,
                            active=active, slots=slots, lanes=lanes,
                            older_unclaimed=older, queue_nowait=deadlines.queue_nowait,
                        )
                        check_admission(record, mode, now=1.)
                        return mode

                    if not room and not pair:
                        # Full, even when both timeouts are explicitly zero.
                        with pytest.raises(OverloadedError):
                            consider()
                    elif queue_timeout == 0 and not pair:
                        with pytest.raises(QueueTimeoutError):
                            consider()
                    elif response_timeout == 0:
                        # Queue-zero is an immediate attempt, not an elapsed
                        # deadline when the required pair is available.
                        with pytest.raises(ResponseTimeoutError):
                            consider()
                    else:
                        mode = consider()
                        if room and queue_timeout != 0:
                            assert mode is AdmissionMode.WAIT
                            assert waiting + 1 <= capacity
                        else:
                            assert mode is AdmissionMode.NOWAIT
                            assert pair
                            assert claim_wait_ms(record, mode, now=1.) == 0

                    assert vars(record) == before
                    assert not record.result.done()
                    cases += 1
    assert cases == 2970


@pytest.mark.asyncio
@pytest.mark.parametrize("waiting,capacity,active,expected", [
    (0, 0, 0, AdmissionMode.NOWAIT),
    (1, 1, 1, AdmissionMode.NOWAIT),  # full W, all existing W already preclaimed
    (0, 1, 0, AdmissionMode.WAIT),    # spare Q even with an immediate free pair
])
async def test_positive_queue_deadline_survives_claim_until_owner_grant(
    waiting, capacity, active, expected,
):
    mode = admission_mode(
        waiting=waiting, queue_capacity=capacity, active=active, slots=2, lanes=2,
        older_unclaimed=False, queue_nowait=False,
    )
    assert mode is expected
    for applied_at in (.05, .1, .2):
        record = _record(admission_deadlines(0., .1, 1.))
        check_admission(record, mode, now=0.)
        assert claim_wait_ms(record, mode, now=0.) == (
            100 if expected is AdmissionMode.WAIT else 0
        )
        # Model only the owner's local transitions; these helpers don't own a
        # queue, protocol identity, grant or dispatch authorization.
        record.phase = _ClaimPhase.PRECLAIM
        assert record.armed_queue_deadline == .1
        assert record.expiry(.05) is None   # e.g. early transport receipt
        if applied_at >= .1:
            assert isinstance(record.expiry(applied_at), QueueTimeoutError)
            with pytest.raises(QueueTimeoutError):
                claim_wait_ms(record, mode, now=applied_at)
        else:
            assert record.expiry(applied_at) is None
            record.queue_armed = False    # eligible grant owner-applied
            record.phase = _ClaimPhase.AUTHORIZED
            assert record.expiry(.2) is None  # delayed control-lane take
            assert isinstance(record.expiry(1.), ResponseTimeoutError)
        assert record.queue_deadline == .1
        assert record.response_deadline == 1.


@pytest.mark.asyncio
@pytest.mark.parametrize("queue_timeout", [0, None])
async def test_zero_or_none_queue_deadline_allows_bounded_nowait_handshake(queue_timeout):
    deadlines = admission_deadlines(0., queue_timeout, 1.)
    mode = admission_mode(
        waiting=0, queue_capacity=0, active=0, slots=1, lanes=1,
        older_unclaimed=False, queue_nowait=deadlines.queue_nowait,
    )
    record = _record(deadlines)
    check_admission(record, mode, now=0.)
    assert mode is AdmissionMode.NOWAIT
    assert claim_wait_ms(record, mode, now=0.) == 0
    record.phase = _ClaimPhase.PRECLAIM
    assert record.armed_queue_deadline is None
    assert record.expiry(.2) is None
    assert isinstance(record.expiry(1.), ResponseTimeoutError)
    with pytest.raises(ResponseTimeoutError):
        claim_wait_ms(record, mode, now=1.)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [AdmissionMode.WAIT, AdmissionMode.NOWAIT])
@pytest.mark.parametrize("q,r,when,error", [
    (.125, .5, .125, QueueTimeoutError),
    (.125, .5, .75, QueueTimeoutError),
    (.5, .125, .125, ResponseTimeoutError),
    (.5, .125, .75, ResponseTimeoutError),
    (.125, .125, .125, QueueTimeoutError),
    (.125, .125, .75, QueueTimeoutError),
    (None, .125, .125, ResponseTimeoutError),
    (.125, None, .125, QueueTimeoutError),
])
async def test_elapsed_deadline_cannot_claim_even_for_capacity_forced_nowait(mode, q, r, when, error):
    record = _record(admission_deadlines(0., q, r))
    with pytest.raises(error):
        claim_wait_ms(record, mode, now=when)
    record.phase = _ClaimPhase.PRECLAIM
    with pytest.raises(error):
        claim_wait_ms(record, mode, now=when)


@pytest.mark.asyncio
@pytest.mark.parametrize("q,r,when,expected", [
    (None, None, 1., 30000),
    (None, 40., 0., 30000),
    (50., None, 19., 30000),
    (30., None, 0., 30000),
    (math.nextafter(30., 0.), None, 0., 30000),
    (None, 1e308, 0., 30000),  # cap before converting to milliseconds
    (1e308, None, 0., 30000),
    (.125, .25, 0., 125),
    (.25, .125, 0., 125),
    (.25, None, .125, 125),
    (None, .25, .125, 125),
    (.25, .125, .0625, 63),   # response deadline is earlier
    (.125, .25, .0625, 63),   # queue deadline is earlier
    (math.nextafter(.043, math.inf), None, 0., 44),
    (.043, None, 0., 43),
    (math.nextafter(.043, 0.), None, 0., 43),
    (2.007, None, 0., 2007),
    (.000001, None, 0., 1),
    (math.nextafter(0., 1.), None, 0., 1),
    (.125, None, math.nextafter(.125, 0.), 1),
    (.25, None, .249999, 1),
])
async def test_wait_policy_is_positive_bounded_ceil_of_remaining_time(q, r, when, expected):
    record = _record(admission_deadlines(0., q, r))
    before = vars(record).copy()
    wait = claim_wait_ms(record, AdmissionMode.WAIT, now=when)
    assert type(wait) is int
    assert wait == expected
    assert 1 <= wait <= 30000
    assert vars(record) == before
    assert not record.result.done()


@pytest.mark.asyncio
async def test_rounding_does_not_extend_local_deadline_or_reset_on_claim():
    deadlines = admission_deadlines(0., .125, .5)
    with pytest.raises(FrozenInstanceError):
        deadlines.queue_deadline = .25
    record = _record(deadlines)
    claim_at = .1249
    wait = claim_wait_ms(record, AdmissionMode.WAIT, now=claim_at)
    assert wait == 1
    record.phase = _ClaimPhase.PRECLAIM
    # The owner's immutable integer from first claim is independent of later
    # local observations. Rounded remote duration is not a local extension.
    assert claim_at + wait / 1000 > deadlines.queue_deadline
    assert isinstance(record.expiry(.125), QueueTimeoutError)
    assert wait == 1
    assert record.armed_queue_deadline == .125


@pytest.mark.parametrize("now,q,r", [
    (1e308, 1e308, None),
    (1e308, None, 1e308),
    (1e10, 1e-20, None),
    (1e10, None, 1e-20),
    (float("nan"), None, None),
    (float("inf"), None, None),
    (-float("inf"), None, None),
    (0., float("nan"), 1.),
    (0., 1., float("inf")),
    (0., -1., None),
    (0., None, -1.),
    (0., True, None),
    (0., None, False),
    (0., 10**1000, None),
])
def test_invalid_deadline_representation_rejected_before_local_admission(now, q, r):
    with pytest.raises(ConfigurationError):
        admission_deadlines(now, q, r)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [AdmissionMode.NOWAIT, AdmissionMode.WAIT])
@pytest.mark.parametrize("now", [float("nan"), float("inf"), -float("inf")])
async def test_nonfinite_claim_clock_cannot_produce_wait_policy(mode, now):
    record = _record(admission_deadlines(0., None, None))
    with pytest.raises(ConfigurationError):
        check_admission(record, mode, now=now)
    with pytest.raises(ConfigurationError):
        claim_wait_ms(record, mode, now=now)


@pytest.mark.asyncio
async def test_claim_policy_cannot_be_used_after_owner_authorization():
    record = _record(admission_deadlines(0., 1., 2.))
    record.phase = _ClaimPhase.AUTHORIZED
    record.queue_armed = False
    with pytest.raises(AssertionError):
        claim_wait_ms(record, AdmissionMode.WAIT, now=.5)


@pytest.mark.asyncio
async def test_every_wire_millisecond_boundary_and_adjacent_float():
    # A multiply-and-ceil alone can under-round a positive fraction on the
    # floating-point boundary. Exhaust the finite wire range, testing both
    # adjacent representable durations as well as each exact represented ms.
    for ms in range(1, 30001):
        seconds = ms / 1000
        for duration, expected in (
            (math.nextafter(seconds, 0.), ms),
            (seconds, ms),
            (math.nextafter(seconds, math.inf), min(ms + 1, 30000)),
        ):
            record = _record(admission_deadlines(0., duration, None))
            assert claim_wait_ms(record, AdmissionMode.WAIT, now=0.) == expected

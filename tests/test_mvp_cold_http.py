"""Cold HTTP observer contracts (no remote or load-generating traffic)."""
from copy import deepcopy
import errno

import pytest

from benchmarks import mvp_cold_http as cold


def row(index, send, terminal, outcome="client_timeout"):
    status, body, error, connect_errno = None, None, "TimeoutError", None
    if outcome == "correct_success":
        status, body, error = 200, '{"status":"ok"}', None
    elif outcome == "connection_refused":
        error, connect_errno = "ConnectError", errno.ECONNREFUSED
    elif outcome == "http_unavailable":
        status, body, error = 503, '{"detail":"unavailable"}', None
    return dict(index=index, send_monotonic=send, terminal_monotonic=terminal,
                outcome=outcome, status=status, body=body, error=error, connect_errno=connect_errno)


@pytest.mark.parametrize(("send", "terminal", "phase"), [
    (1., 2., "before_qualification"),
    (1., 4., "starts_before_overlaps_qualification"),
    (3., 4., "within_qualification"),
    (4., 6., "starts_in_qualification_ends_after"),
    (5., 6., "after_qualification"),
])
def test_classifies_against_guard_interval(send, terminal, phase):
    assert cold.interval(send, terminal, 3., 5.) == phase


def test_unavailable_is_not_success_latency():
    rows = [row(0, 1., 2.), row(1, 3., 3.1, "connection_refused"),
            row(2, 4., 4.1, "http_unavailable"), row(3, 4.5, 5.5, "correct_success")]
    report = cold.summarize_attempts(rows, 3., 5., 5.2)
    assert report["invalid_reasons"] == []
    assert report["qualification_send_count"] == 3
    assert report["qualification_send_outcomes"] == {
        "connection_refused": 1, "http_unavailable": 1, "correct_success": 1}
    assert report["correct_latency_ms"] == [1000.]
    assert all(r["correct_latency_ms"] is None for r in report["attempts"][:-1])
    assert not report["attempts"][-1]["send_after_server_ready"]


def test_no_during_startup_send_is_not_covered():
    report = cold.summarize_attempts([row(0, 5.3, 5.4, "correct_success")], 3., 5., 5.2)
    assert report["qualification_send_count"] == 0
    assert "no_light_send_during_guard_qualification" in report["invalid_reasons"]


def test_success_requires_valid_response_and_server_readiness_and_terminal_position():
    rows = [row(0, 3., 3.1), row(1, 4., 4.1, "correct_success")]
    assert "inconsistent_correct_light_response" in cold.summarize_attempts(rows, 3., 5., 5.2)["invalid_reasons"]
    rows[-1].update(terminal_monotonic=5.3, body='{"status":"bad"}')
    assert "inconsistent_http_response" in cold.summarize_attempts(rows, 3., 5., 5.2)["invalid_reasons"]
    rows[-1]["body"] = '{"status":"ok"}'
    rows.append(row(2, 6., 6.1))
    assert "missing_or_nonterminal_first_correct_light" in cold.summarize_attempts(rows, 3., 5., 5.2)["invalid_reasons"]


def test_clock_identity_and_raw_outcome_consistency():
    rows = [row(0, 3., 3.1, "connection_refused"), row(1, 5.3, 5.4, "correct_success")]
    assert cold.summarize_attempts(rows, 3., 5., 5.2)["invalid_reasons"] == []
    for index, key, value in [(0, "connect_errno", None), (1, "index", 0),
                              (1, "send_monotonic", 2.), (0, "terminal_monotonic", float("nan"))]:
        altered = deepcopy(rows)
        altered[index][key] = value
        assert cold.summarize_attempts(altered, 3., 5., 5.2)["invalid_reasons"]


def test_connection_refusal_requires_actual_refusal_errno():
    cause = OSError(errno.ECONNREFUSED, "refused")
    wrapped = RuntimeError("wrapper")
    wrapped.__cause__ = cause
    assert cold.refused(ExceptionGroup("attempt", [wrapped]))
    assert not cold.refused(OSError(errno.ENETUNREACH, "unreachable"))
    assert cold.response_outcome(200, '{"status":"ok"}') == "correct_success"
    assert cold.response_outcome(200, 'not json') == "incorrect_response"
    assert cold.response_outcome(503, '{"status":"ok"}') == "http_unavailable"
    assert cold.response_outcome(302, '{"status":"ok"}') == "unexpected_http_status"


def test_permission_unknown_is_not_process_group_disappearance(monkeypatch):
    def probe_error(*args):
        raise PermissionError(errno.EPERM, "not confirmed")

    # Native Windows has no os.killpg. Exercise that case on every host
    # without calling an actual process-group API.
    monkeypatch.delattr(cold.os, "killpg", raising=False)
    assert not hasattr(cold.os, "killpg")
    monkeypatch.setattr(cold.os, "killpg", probe_error, raising=False)
    assert cold.group_state(1234) == "unknown_permission"

    def missing(*args):
        raise ProcessLookupError(errno.ESRCH, "gone")

    monkeypatch.setattr(cold.os, "killpg", missing)
    assert cold.group_state(1234) == "gone"


def test_cli_rejects_windows_before_launch(monkeypatch, tmp_path):
    output = tmp_path / "never-created"
    monkeypatch.setattr(cold.sys, "platform", "win32")
    monkeypatch.setattr(cold.sys, "argv", ["mvp_cold_http", "--output", str(output)])

    def unexpected_run(*args):
        pytest.fail("unsupported platform must not enter the observation runner")

    monkeypatch.setattr(cold, "run", unexpected_run)
    with pytest.raises(SystemExit) as error:
        cold.main()
    assert error.value.code == 2
    assert not output.exists()

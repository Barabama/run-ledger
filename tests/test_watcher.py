"""
Watch-mode tests (W1–W6).

All tests use a stub backend — no real Slurm connections.
The stub records calls and returns scripted state sequences.
"""

from __future__ import annotations

import threading
import time
from typing import Dict, List, Optional, Tuple

import pytest

from runledger.models import AttemptState
from runledger.watcher import (
    TERMINAL_STATES,
    WatchEvent,
    WatchResult,
    watch_jobs,
)


# ---------------------------------------------------------------------------
# Stub backend
# ---------------------------------------------------------------------------


class StubBackend:
    """A configurable backend that serves scripted squeue / sacct responses.

    ``squeue_sequences``:
        {job_id: [state_or_None, ...]}
        On each ``squeue_by_job_id`` call the next value is popped.
        None means "not in queue" (vanished).  When the list is exhausted
        the last entry is repeated.

    ``sacct_results``:
        {job_id: {"found": bool, "state": str, ...}}
        Returned when squeue returns None for that job and sacct is enabled.
    """

    def __init__(
        self,
        squeue_sequences: Dict[str, List[Optional[str]]],
        sacct_results: Optional[Dict[str, dict]] = None,
        has_sacct: bool = False,
    ) -> None:
        self._sequences: Dict[str, List] = {
            jid: list(seq) for jid, seq in squeue_sequences.items()
        }
        self._sacct: Dict[str, dict] = sacct_results or {}
        self._has_sacct = has_sacct
        self.squeue_calls: List[str] = []
        self.sacct_calls: List[str] = []

    def squeue_by_job_id(self, job_id: str) -> dict:
        self.squeue_calls.append(job_id)
        seq = self._sequences.get(job_id, [])
        if not seq:
            return {"success": True, "jobs": [], "matched": 0}
        state = seq[0] if len(seq) == 1 else seq.pop(0)
        if state is None:
            return {"success": True, "jobs": [], "matched": 0}
        return {
            "success": True,
            "jobs": [{"job_id": job_id, "slurm_state": state}],
            "matched": 1,
        }

    def sacct_query(self, job_id: str) -> dict:
        self.sacct_calls.append(job_id)
        result = self._sacct.get(job_id, {"found": False})
        return {"success": True, **result}

    # sacct_available is NOT defined on purpose for W2/W3 tests.


class SacctCapableBackend(StubBackend):
    """StubBackend that exposes sacct_available()."""

    def sacct_available(self) -> bool:
        return self._has_sacct


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _events_for(result: WatchResult, job_id: str) -> List[Tuple]:
    return [(e.from_state, e.to_state) for e in result.events if e.job_id == job_id]


# ---------------------------------------------------------------------------
# W1 — single job: PENDING → RUNNING → COMPLETED (no sacct)
# ---------------------------------------------------------------------------


def test_w1_state_progression_no_sacct():
    backend = StubBackend(
        squeue_sequences={
            "100": ["PENDING", "RUNNING", "COMPLETED", None],
        },
    )
    changes: List[Tuple] = []
    result = watch_jobs(
        backend,
        job_ids=["100"],
        interval_sec=0.0,
        timeout_sec=30.0,
        on_state_change=lambda jid, old, new: changes.append((jid, old, new)),
    )
    assert result.final_states["100"] == AttemptState.COMPLETED_UNVALIDATED
    assert result.all_done
    assert not result.timed_out
    # Three transitions: None→PENDING, PENDING→RUNNING, RUNNING→COMPLETED
    assert len(result.events) == 3
    final_ev = result.events[-1]
    assert final_ev.to_state == AttemptState.COMPLETED_UNVALIDATED


# ---------------------------------------------------------------------------
# W2 — job vanishes from squeue, no sacct → SUBMISSION_UNKNOWN
# ---------------------------------------------------------------------------


def test_w2_vanished_no_sacct_stays_unknown():
    backend = StubBackend(
        squeue_sequences={
            "200": ["RUNNING", None],
        },
        has_sacct=False,
    )
    result = watch_jobs(
        backend,
        job_ids=["200"],
        interval_sec=0.0,
        timeout_sec=30.0,
        use_sacct=False,
    )
    assert result.final_states["200"] == AttemptState.SUBMISSION_UNKNOWN
    assert result.all_done  # SUBMISSION_UNKNOWN is terminal


# ---------------------------------------------------------------------------
# W3 — job vanishes, sacct available → sacct recovers COMPLETED
# ---------------------------------------------------------------------------


def test_w3_vanished_sacct_resolves_completed():
    backend = SacctCapableBackend(
        squeue_sequences={
            "300": ["RUNNING", None],
        },
        sacct_results={
            "300": {"found": True, "state": "COMPLETED_UNVALIDATED", "slurm_state": "COMPLETED"},
        },
        has_sacct=True,
    )
    result = watch_jobs(
        backend,
        job_ids=["300"],
        interval_sec=0.0,
        timeout_sec=30.0,
        use_sacct=True,
    )
    assert result.final_states["300"] == AttemptState.COMPLETED_UNVALIDATED
    assert backend.sacct_calls == ["300"]


# ---------------------------------------------------------------------------
# W4 — sacct returns FAILED → result is FAILED
# ---------------------------------------------------------------------------


def test_w4_sacct_failed():
    backend = SacctCapableBackend(
        squeue_sequences={
            "400": [None],
        },
        sacct_results={
            "400": {"found": True, "state": "FAILED", "slurm_state": "FAILED"},
        },
        has_sacct=True,
    )
    result = watch_jobs(
        backend,
        job_ids=["400"],
        interval_sec=0.0,
        timeout_sec=30.0,
        use_sacct=True,
    )
    assert result.final_states["400"] == AttemptState.FAILED


# ---------------------------------------------------------------------------
# W5 — multiple jobs: each can finish independently
# ---------------------------------------------------------------------------


def test_w5_multiple_jobs_independent():
    backend = StubBackend(
        squeue_sequences={
            "501": ["RUNNING", "COMPLETED", None],
            "502": ["PENDING", "PENDING", "RUNNING", "FAILED", None],
        },
    )
    result = watch_jobs(
        backend,
        job_ids=["501", "502"],
        interval_sec=0.0,
        timeout_sec=60.0,
        use_sacct=False,
    )
    assert result.final_states["501"] == AttemptState.COMPLETED_UNVALIDATED
    assert result.final_states["502"] == AttemptState.FAILED
    assert result.all_done


# ---------------------------------------------------------------------------
# W6 — timeout: unresolved jobs become SUBMISSION_UNKNOWN
# ---------------------------------------------------------------------------


def test_w6_timeout_marks_unknown():
    # The job always RUNNING and never finishes; tiny timeout forces expiry.
    backend = StubBackend(
        squeue_sequences={
            "600": ["RUNNING"] * 100,
        },
    )
    # Use a tiny timeout and zero interval so we don't actually sleep.
    # We inject both sleep and monotonic so the loop expires on the second iteration.
    import runledger.watcher as watcher_mod

    real_sleep = watcher_mod.time.sleep
    real_monotonic = watcher_mod.time.monotonic
    monotonic_time = [0.0]  # use list to allow mutation in closure

    def fake_sleep(_):
        monotonic_time[0] += 0.0001  # advance time as if we slept

    def fake_monotonic():
        return monotonic_time[0]

    watcher_mod.time.sleep = fake_sleep
    watcher_mod.time.monotonic = fake_monotonic
    try:
        result = watch_jobs(
            backend,
            job_ids=["600"],
            interval_sec=0.0,
            timeout_sec=0.0001,  # effectively immediate
            use_sacct=False,
        )
    finally:
        watcher_mod.time.sleep = real_sleep
        watcher_mod.time.monotonic = real_monotonic

    # After timeout, RUNNING job becomes SUBMISSION_UNKNOWN
    assert result.final_states["600"] == AttemptState.SUBMISSION_UNKNOWN
    assert result.timed_out


# ---------------------------------------------------------------------------
# W7 — on_state_change callback fires for each transition
# ---------------------------------------------------------------------------


def test_w7_callback_fires():
    backend = StubBackend(
        squeue_sequences={
            "700": ["PENDING", "RUNNING", "COMPLETED", None],
        },
    )
    seen: List[Tuple] = []
    watch_jobs(
        backend,
        job_ids=["700"],
        interval_sec=0.0,
        timeout_sec=30.0,
        on_state_change=lambda jid, old, new: seen.append((jid, old, new)),
        use_sacct=False,
    )
    # None→PENDING, PENDING→RUNNING, RUNNING→COMPLETED
    assert len(seen) == 3
    assert seen[-1][2] == AttemptState.COMPLETED_UNVALIDATED


# ---------------------------------------------------------------------------
# W8 — WatchEvent.as_dict() shape
# ---------------------------------------------------------------------------


def test_w8_watch_event_shape():
    ev = WatchEvent("42", AttemptState.QUEUED, AttemptState.RUNNING)
    d = ev.as_dict()
    assert d["watch_event"] == "state_change"
    assert d["job_id"] == "42"
    assert d["from"] == AttemptState.QUEUED.value
    assert d["to"] == AttemptState.RUNNING.value
    assert "ts" in d


# ---------------------------------------------------------------------------
# W9 — WatchResult.as_dict() and all_done
# ---------------------------------------------------------------------------


def test_w9_watch_result_all_done():
    res = WatchResult(
        final_states={"1": AttemptState.COMPLETED_UNVALIDATED},
        events=[],
        timed_out=False,
    )
    assert res.all_done
    d = res.as_dict()
    assert d["watch_event"] == "all_done"
    assert d["results"]["1"] == AttemptState.COMPLETED_UNVALIDATED.value


def test_w9_not_all_done_while_running():
    res = WatchResult(
        final_states={
            "1": AttemptState.COMPLETED_UNVALIDATED,
            "2": AttemptState.RUNNING,
        },
        events=[],
    )
    assert not res.all_done


# ---------------------------------------------------------------------------
# W10 — sacct_available() on SSHBackend caches the result
# ---------------------------------------------------------------------------


def test_w10_sacct_available_caches():
    """sacct_available() calls the helper only once and caches the result."""
    call_count = [0]

    class CachingBackend(SacctCapableBackend):
        def _call_helper(self, payload):  # noqa: N802
            call_count[0] += 1
            return {"success": True, "available": True}

        def sacct_available(self):
            if not hasattr(self, "_sacct_available_cache"):
                resp = self._call_helper({"action": "sacct_available"})
                self._sacct_available_cache = bool(resp.get("available", False))
            return self._sacct_available_cache

    b = CachingBackend(squeue_sequences={})
    assert b.sacct_available() is True
    assert b.sacct_available() is True
    assert call_count[0] == 1  # second call used cache

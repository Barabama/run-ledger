"""
Run Ledger watch mode — client-side polling for Slurm job state changes.

This module provides a lightweight, cluster-agnostic watch loop that polls
the remote helper via the existing SSHBackend (or any backend that exposes
``squeue_by_job_ids`` and optionally ``sacct_query``).  The helper itself
is unchanged: watch is a pure client-side loop over single-request/response
calls.

Design
------
Two polling strategies, selected automatically per cluster:

``sacct``-aware (hy_fzu-style):
    After a job disappears from ``squeue``, the client calls
    ``helper.sacct`` to look it up in the accounting database.  This
    gives a definitive COMPLETED / FAILED outcome even after MinJobAge.

``squeue``-only (429pro/B5070-style):
    When ``squeue`` returns nothing the state cannot be determined without
    accounting data.  The watcher marks it ``SUBMISSION_UNKNOWN`` and
    stops polling that job.  Callers should use a short interval (≤ 15 s)
    so there is a reasonable chance of catching the job while it is still
    visible.

Usage
-----
::

    from runledger.watcher import watch_jobs
    from runledger.backends.ssh import SSHBackend

    backend = SSHBackend(host="10.144.144.1", ...)
    results = watch_jobs(
        backend,
        job_ids=["73106", "73107"],
        interval_sec=15,
        timeout_sec=3600,
        on_state_change=lambda jid, old, new: print(f"{jid}: {old} -> {new}"),
    )
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional

from runledger.models import AttemptState

__all__ = [
    "WatchResult",
    "WatchEvent",
    "watch_jobs",
    "TERMINAL_STATES",
]

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

#: States from which a job will never move again.
TERMINAL_STATES: frozenset[AttemptState] = frozenset(
    {
        AttemptState.COMPLETED_UNVALIDATED,
        AttemptState.FAILED,
        AttemptState.TIMEOUT,
        AttemptState.NODE_FAIL,
        AttemptState.CANCELLED,
        AttemptState.REJECTED,
        AttemptState.SUBMISSION_UNKNOWN,
        AttemptState.NEEDS_RECONCILE,
    }
)

# Map of raw state strings the helper returns to AttemptState values.
# The helper may return either the lower-case enum value or the upper-case
# name (the JSON ledger uses both depending on context).
_STATE_ALIASES: Dict[str, AttemptState] = {
    s.value: s for s in AttemptState
} | {
    s.name: s for s in AttemptState
}


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


class WatchEvent:
    """A single state-change notification emitted by :func:`watch_jobs`."""

    __slots__ = ("job_id", "from_state", "to_state", "ts")

    def __init__(
        self,
        job_id: str,
        from_state: Optional[AttemptState],
        to_state: AttemptState,
    ) -> None:
        self.job_id = job_id
        self.from_state = from_state
        self.to_state = to_state
        self.ts = datetime.now(timezone.utc)

    def as_dict(self) -> dict:
        return {
            "watch_event": "state_change",
            "job_id": self.job_id,
            "from": self.from_state.value if self.from_state else None,
            "to": self.to_state.value,
            "ts": self.ts.isoformat(),
        }

    def __repr__(self) -> str:  # pragma: no cover
        return (
            f"WatchEvent({self.job_id!r}: "
            f"{self.from_state} -> {self.to_state} @ {self.ts.isoformat()})"
        )


class WatchResult:
    """Final outcome of a :func:`watch_jobs` call."""

    __slots__ = ("final_states", "timed_out", "events")

    def __init__(
        self,
        final_states: Dict[str, AttemptState],
        events: List[WatchEvent],
        timed_out: bool = False,
    ) -> None:
        self.final_states = final_states
        self.events = events
        self.timed_out = timed_out

    @property
    def all_done(self) -> bool:
        return all(s in TERMINAL_STATES for s in self.final_states.values())

    def as_dict(self) -> dict:
        return {
            "watch_event": "all_done",
            "results": {jid: s.value for jid, s in self.final_states.items()},
            "timed_out": self.timed_out,
            "ts": datetime.now(timezone.utc).isoformat(),
        }

    def __repr__(self) -> str:  # pragma: no cover
        return f"WatchResult(final={self.final_states}, timed_out={self.timed_out})"


# ---------------------------------------------------------------------------
# Polling core
# ---------------------------------------------------------------------------


def _normalise_state(raw) -> Optional[AttemptState]:
    """Map a raw state string (helper response) to AttemptState, if known."""
    if raw is None:
        return None
    key = str(raw).strip().upper()
    if not key:
        return None
    if key in _STATE_ALIASES:
        return _STATE_ALIASES[key]
    # Slurm-native states that arrive unmapped (e.g. from sacct)
    return _SLURM_NATIVE.get(key)


_SLURM_NATIVE: Dict[str, AttemptState] = {
    "COMPLETED": AttemptState.COMPLETED_UNVALIDATED,
    "FAILED": AttemptState.FAILED,
    "TIMEOUT": AttemptState.TIMEOUT,
    "NODE_FAIL": AttemptState.NODE_FAIL,
    "CANCELLED": AttemptState.CANCELLED,
    "OUT_OF_MEMORY": AttemptState.FAILED,
    "BOOT_FAIL": AttemptState.NODE_FAIL,
    "PREEMPTED": AttemptState.FAILED,
    "RUNNING": AttemptState.RUNNING,
    "PENDING": AttemptState.QUEUED,
}


def _query_job(
    backend,
    job_id: str,
    use_sacct: bool,
) -> Optional[AttemptState]:
    """Query one job's state via the backend.

    Order of evidence: squeue first (live view), then sacct (history)
    only when the job has vanished from squeue and the cluster has it.
    """
    sq = backend.squeue_by_job_id(job_id) if hasattr(
        backend, "squeue_by_job_id"
    ) else backend.squeue()

    if not sq.get("success"):
        # Query failure is never evidence about the job itself.
        return None

    jobs = sq.get("jobs") or []
    for job in jobs:
        if str(job.get("job_id")) == job_id:
            return _normalise_state(
                job.get("slurm_state") or job.get("state")
            )

    # Vanished from squeue: try accounting before declaring unknown.
    if use_sacct and hasattr(backend, "sacct_query"):
        acc = backend.sacct_query(job_id)
        if acc.get("success") and acc.get("found"):
            return _normalise_state(acc.get("state"))

    # squeue query succeeded but returned no record for this job — it has
    # vanished and we have no accounting data to recover the outcome.
    return AttemptState.SUBMISSION_UNKNOWN


def watch_jobs(
    backend,
    job_ids: List[str],
    *,
    interval_sec: float = 15.0,
    timeout_sec: float = 3600.0,
    on_state_change: Optional[
        Callable[[str, Optional[AttemptState], AttemptState], None]
    ] = None,
    use_sacct: Optional[bool] = None,
    verbose: bool = False,
) -> WatchResult:
    """Poll ``job_ids`` and return their final states.

    Only calls back on state changes, so a long watch costs one squeue
    round-trip per interval regardless of how many jobs are watched
    (the helper's squeue returns all of the user's jobs at once).
    """
    if use_sacct is None:
        use_sacct = hasattr(backend, "sacct_query")

    states: Dict[str, Optional[AttemptState]] = {jid: None for jid in job_ids}
    events: List[WatchEvent] = []
    deadline = time.monotonic() + timeout_sec
    deadline_hit = False

    while True:
        # One squeue round-trip covers every non-terminal job.
        live: Dict[str, Optional[AttemptState]] = {}
        pending_ids = [jid for jid, s in states.items() if s not in TERMINAL_STATES]
        if not pending_ids:
            break

        for jid in pending_ids:
            new_state = _query_job(backend, jid, use_sacct)
            live[jid] = new_state

        changed = False
        for jid in pending_ids:
            new_state = live[jid]
            if new_state is None:
                continue  # no evidence this round
            if new_state != states[jid]:
                old = states[jid]
                states[jid] = new_state
                event = WatchEvent(jid, old, new_state)
                events.append(event)
                changed = True
                if verbose:
                    print(_render_event(event), flush=True)
                if on_state_change:
                    on_state_change(jid, old, new_state)

        if all(s in TERMINAL_STATES for s in states.values()):
            break

        if time.monotonic() >= deadline:
            deadline_hit = True
            # Deadline hit: any unresolved job (including those with stale live state)
            # becomes SUBMISSION_UNKNOWN rather than silently reporting a stale state.
            for jid, s in states.items():
                if s not in TERMINAL_STATES:
                    states[jid] = AttemptState.SUBMISSION_UNKNOWN
            break

        time.sleep(interval_sec)

    final = {
        jid: (s if s is not None else AttemptState.SUBMISSION_UNKNOWN)
        for jid, s in states.items()
    }
    # timed_out=True if the deadline was hit (jobs may be SUBMISSION_UNKNOWN
    # either from vanishing squeue with no sacct, or from deadline expiry).
    timed_out = deadline_hit

    return WatchResult(final, events, timed_out=timed_out)


def _render_event(event: WatchEvent) -> str:
    import json

    return json.dumps(event.as_dict(), ensure_ascii=False)

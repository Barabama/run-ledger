"""客户端 watch 循环（按 job_id 字符串轮询 Slurm 状态）。

契约（数据模型 ADR-17-04）：
- **观察器超时不改写已知作业事实**：到达 ``timeout_sec`` 时 ``timed_out=True``、
  ``all_done=False``，仍在排队的作业保持 ``QUEUED`` / ``RUNNING``，而不是被篡改成
  ``SUBMISSION_UNKNOWN`` 再谎报 ``all_done=True``。
- ``SUBMISSION_UNKNOWN`` / ``NEEDS_RECONCILE`` / ``LOST`` 不是作业成功终态：
  ``all_done`` 为 ``True`` 仅在所有作业都到达确定的调度器终态（含取消/失败，
  或确认完成）时成立；调用方应结合 ``all_succeeded`` / ``failed`` 判断是否成功。
- **每轮只查询一次队列**（若后端提供批量接口）：100 个作业不会发起 100 次查询；
  仅在兼容只有 ``squeue_by_job_id`` 的简化后端时按作业回退。
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from .models import AttemptState

__all__ = [
    "WatchResult",
    "WatchEvent",
    "watch_jobs",
    "TERMINAL_STATES",
    "SUCCESS_STATES",
]

# 已确定不会再变化的终态（调度器结论明确，或本地账本已确定拒绝/人工裁决）
TERMINAL_STATES: frozenset[AttemptState] = frozenset(
    {
        AttemptState.COMPLETED_UNVALIDATED,
        AttemptState.SUCCEEDED,
        AttemptState.ARTIFACT_INVALID,
        AttemptState.FINISHED_UNVERIFIED,
        AttemptState.FAILED,
        AttemptState.TIMEOUT,
        AttemptState.NODE_FAIL,
        AttemptState.CANCELLED,
        AttemptState.REJECTED,
        AttemptState.NOT_SUBMITTED,
        AttemptState.LOST,
    }
)

# 仅代表“正常结束”的状态（不代表产物已验收通过，除 SUCCEEDED 外）
SUCCESS_STATES: frozenset[AttemptState] = frozenset(
    {AttemptState.COMPLETED_UNVALIDATED, AttemptState.SUCCEEDED}
)

_STATE_ALIASES: Dict[str, AttemptState] = {s.value: s for s in AttemptState} | {
    s.name: s for s in AttemptState
}

_SLURM_NATIVE: Dict[str, AttemptState] = {
    "COMPLETED": AttemptState.COMPLETED_UNVALIDATED,
    "FAILED": AttemptState.FAILED,
    "TIMEOUT": AttemptState.TIMEOUT,
    "NODE_FAIL": AttemptState.NODE_FAIL,
    "CANCELLED": AttemptState.CANCELLED,
    "CANCELLED+": AttemptState.CANCELLED,
    "OUT_OF_MEMORY": AttemptState.FAILED,
    "BOOT_FAIL": AttemptState.NODE_FAIL,
    "PREEMPTED": AttemptState.FAILED,
    "DEADLINE": AttemptState.TIMEOUT,
    "RUNNING": AttemptState.RUNNING,
    "PENDING": AttemptState.QUEUED,
    "CONFIGURING": AttemptState.QUEUED,
    "COMPLETING": AttemptState.RUNNING,
}


class WatchEvent:
    """单次状态变化通知。"""

    __slots__ = ("job_id", "from_state", "to_state", "ts")

    def __init__(self, job_id: str, from_state: Optional[AttemptState], to_state: AttemptState) -> None:
        self.job_id = str(job_id)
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

    def __repr__(self) -> str:
        return f"WatchEvent({self.job_id!r}: {self.from_state} -> {self.to_state})"


class WatchResult:
    """watch 最终结果。"""

    __slots__ = ("final_states", "events", "timed_out")

    def __init__(self, final_states: Dict[str, AttemptState], events: List[WatchEvent], timed_out: bool = False) -> None:
        self.final_states = dict(final_states)
        self.events = list(events)
        self.timed_out = bool(timed_out)

    @property
    def all_done(self) -> bool:
        return bool(self.final_states) and all(s in TERMINAL_STATES for s in self.final_states.values())

    @property
    def all_succeeded(self) -> bool:
        return self.all_done and all(s in SUCCESS_STATES for s in self.final_states.values())

    def as_dict(self) -> dict:
        return {
            "watch_event": "all_done",
            "results": {jid: s.value for jid, s in self.final_states.items()},
            "all_done": self.all_done,
            "all_succeeded": self.all_succeeded,
            "timed_out": self.timed_out,
            "ts": datetime.now(timezone.utc).isoformat(),
        }


def _normalise_state(raw: Any) -> Optional[AttemptState]:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or text.upper() == "NOT_FOUND":
        return None
    if text in _STATE_ALIASES:
        return _STATE_ALIASES[text]
    key = text.upper()
    if key in _STATE_ALIASES:
        return _STATE_ALIASES[key]
    return _SLURM_NATIVE.get(key)


def _poll_round(backend: Any, pending_ids: List[str], use_sacct: bool) -> Dict[str, Optional[AttemptState]]:
    """执行一轮查询。优先单次批量查询全部 pending_ids。"""
    found: Dict[str, Optional[AttemptState]] = {jid: None for jid in pending_ids}
    used_batch = False
    if hasattr(backend, "squeue"):
        try:
            records = backend.squeue()
            used_batch = True
            want = set(pending_ids)
            for r in records:
                jid = str(getattr(r, "job_id", None) or (r.get("job_id") if isinstance(r, dict) else ""))
                if jid in want:
                    raw_st = getattr(r, "slurm_state", None) if not isinstance(r, dict) else (r.get("slurm_state") or r.get("state"))
                    found[jid] = _normalise_state(raw_st)
        except Exception:
            # 批量查询异常：不把查询异常当成 0 匹配；若支持单个查询则继续尝试单个
            used_batch = False

    if not used_batch and hasattr(backend, "squeue_by_job_id"):
        for jid in pending_ids:
            try:
                sq = backend.squeue_by_job_id(jid)
            except Exception:
                continue
            if not sq.get("success", True):
                continue
            jobs = sq.get("jobs") or []
            matched = [j for j in jobs if str(j.get("job_id")) == str(jid)]
            if matched:
                j = matched[0]
                found[jid] = _normalise_state(j.get("slurm_state") or j.get("state"))

    # 对队列里没查到的作业，若 sacct 明确可用则查历史补充
    if use_sacct and hasattr(backend, "sacct_query"):
        can_sacct = True
        if hasattr(backend, "sacct_available"):
            try:
                can_sacct = bool(backend.sacct_available())
            except Exception:
                can_sacct = False
        if can_sacct:
            for jid in pending_ids:
                if found[jid] is None:
                    try:
                        acc = backend.sacct_query(jid)
                    except Exception:
                        continue
                    if acc.get("success", True) and acc.get("found"):
                        found[jid] = _normalise_state(acc.get("state") or acc.get("slurm_state"))
    return found


def watch_jobs(
    backend: Any,
    job_ids: List[str],
    *,
    interval_sec: float = 15.0,
    timeout_sec: float = 3600.0,
    on_state_change: Optional[Callable[[str, Optional[AttemptState], AttemptState], None]] = None,
    use_sacct: Optional[bool] = None,
    verbose: bool = False,
) -> WatchResult:
    """轮询 ``job_ids``（字符串 ID，不做 int 转换）直到全部到达终态或超时。

    作业从队列消失且 sacct 不可用/无记录时，不立即把 RUNNING 判死为成功；
    标记为 ``NEEDS_RECONCILE``（状态不确定，需要核对回执/账本），且 ``all_done=False``，
    持续观察直到超时或重新出现/拿到回执证据——绝不因为超 300s 消失就报告“完成”。
    """
    jid_list = [str(j) for j in job_ids]
    if use_sacct is None:
        if hasattr(backend, "sacct_available"):
            try:
                use_sacct = bool(backend.sacct_available())
            except Exception:
                use_sacct = False
        else:
            use_sacct = hasattr(backend, "sacct_query")

    states: Dict[str, Optional[AttemptState]] = {jid: None for jid in jid_list}
    events: List[WatchEvent] = []
    start = time.monotonic()
    deadline = start + max(0.0, float(timeout_sec))

    while True:
        pending_ids = [jid for jid in jid_list if states[jid] not in TERMINAL_STATES]
        if not pending_ids:
            break

        round_states = _poll_round(backend, pending_ids, bool(use_sacct))
        for jid in pending_ids:
            new_state = round_states.get(jid)
            if new_state is None:
                # 队列没查到：如果之前已经是 QUEUED/RUNNING，说明作业离开了队列且无 accounting，
                # 标记为 NEEDS_RECONCILE（而非保持假 RUNNING 或假成功），但仍不把它算作完成终态。
                if states[jid] in (AttemptState.QUEUED, AttemptState.RUNNING):
                    new_state = AttemptState.NEEDS_RECONCILE
                else:
                    continue

            if new_state != states[jid]:
                old = states[jid]
                states[jid] = new_state
                event = WatchEvent(jid, old, new_state)
                events.append(event)
                if verbose:
                    import json
                    print(json.dumps(event.as_dict(), ensure_ascii=False), flush=True)
                if on_state_change:
                    on_state_change(jid, old, new_state)

        if all(s in TERMINAL_STATES for s in states.values()):
            break
        if time.monotonic() >= deadline:
            final_states = {
                jid: (s if s is not None else AttemptState.SUBMISSION_UNKNOWN)
                for jid, s in states.items()
            }
            return WatchResult(final_states, events, timed_out=True)

        remaining = max(0.0, deadline - time.monotonic())
        sleep_for = min(max(0.0, float(interval_sec)), remaining) if interval_sec > 0 else 0.0
        if sleep_for > 0:
            time.sleep(sleep_for)
        elif time.monotonic() >= deadline:
            # interval=0 时也检查 deadline 是否已到
            pass
        if interval_sec <= 0 and timeout_sec <= 0:
            continue

    final = {jid: (s if s is not None else AttemptState.SUBMISSION_UNKNOWN) for jid, s in states.items()}
    return WatchResult(final, events, timed_out=False)

"""Watch-mode 外部契约测试（字符串 ID、批量查询往返、超时与消失不误报完成）。"""

from __future__ import annotations

from typing import Dict, List, Optional

import pytest

from runledger.models import AttemptState, JobRecord
from runledger.watcher import WatchEvent, WatchResult, watch_jobs


class BatchStubBackend:
    """只记录批量 ``squeue()`` 调用的模拟后端（验证 N 个作业每轮一次查询）。"""

    def __init__(self, sequences: Dict[str, List[Optional[str]]]) -> None:
        self.sequences = {k: list(v) for k, v in sequences.items()}
        self.batch_calls = 0
        self.single_calls: List[str] = []

    def squeue(self) -> List[JobRecord]:
        self.batch_calls += 1
        active_ids = list(self.sequences.keys())
        # 只推进仍在变化的序列索引：用每作业计数器模拟外部时序
        out = []
        counters = getattr(self, "_counters", {})
        for jid in active_ids:
            seq = self.sequences[jid]
            idx = min(counters.get(jid, 0), len(seq) - 1)
            st = seq[idx]
            counters[jid] = counters.get(jid, 0) + 1
            if st is not None:
                out.append(JobRecord(job_id=str(jid), slurm_state=st))
        self._counters = counters
        return out

    def squeue_by_job_id(self, job_id: str) -> dict:
        self.single_calls.append(job_id)
        return {"success": True, "jobs": []}


def test_watch_string_ids_preserved_and_one_batch_call_per_round():
    b = BatchStubBackend({
        "501": ["PENDING", "RUNNING", "COMPLETED"],
        "502": ["PENDING", "COMPLETED"],
        "503": ["PENDING", "FAILED"],
    })
    result = watch_jobs(b, job_ids=["501", "502", "503"], interval_sec=0, timeout_sec=30)
    assert set(result.final_states) == {"501", "502", "503"}
    assert all(isinstance(k, str) for k in result.final_states)
    assert result.final_states["501"] == AttemptState.COMPLETED_UNVALIDATED
    assert result.final_states["503"] == AttemptState.FAILED
    assert result.timed_out is False
    assert result.all_done is True  # 都到达确定终态
    assert result.all_succeeded is False  # 但有失败/非成功作业
    assert b.single_calls == []
    assert b.batch_calls <= 5  # 3 个作业全程只走了少量批量轮次，而不是 3*N 次单查


def test_watch_timeout_preserves_known_running_state():
    class RunningBackend:
        def squeue(self):
            return [JobRecord(job_id="600", slurm_state="RUNNING")]

    result = watch_jobs(RunningBackend(), ["600"], interval_sec=0.01, timeout_sec=0.03, use_sacct=False)
    assert result.timed_out is True
    assert result.all_done is False
    assert result.all_succeeded is False
    # 关键契约：watch 超时只结束等待，不把仍 RUNNING 的作业篡改成 SUBMISSION_UNKNOWN
    assert result.final_states["600"] == AttemptState.RUNNING
    assert result.as_dict()["timed_out"] is True


def test_watch_vanished_job_without_sacct_is_not_reported_as_success():
    class VanishingBackend:
        def __init__(self):
            self.calls = 0

        def squeue(self):
            self.calls += 1
            if self.calls == 1:
                return [JobRecord(job_id="200", slurm_state="RUNNING")]
            return []

    result = watch_jobs(VanishingBackend(), ["200"], interval_sec=0, timeout_sec=0.05, use_sacct=False)
    assert result.all_succeeded is False
    assert result.final_states["200"] not in (
        AttemptState.COMPLETED_UNVALIDATED, AttemptState.SUCCEEDED,
    )
    assert result.final_states["200"] in (AttemptState.NEEDS_RECONCILE, AttemptState.SUBMISSION_UNKNOWN)


def test_watch_sacct_recovers_completed_after_queue_disappear():
    class SacctBackend:
        def squeue(self):
            return []

        def sacct_available(self):
            return True

        def sacct_query(self, job_id):
            return {"success": True, "found": True, "state": "COMPLETED_UNVALIDATED", "slurm_state": "COMPLETED"}

    result = watch_jobs(SacctBackend(), ["300"], interval_sec=0, timeout_sec=2, use_sacct=True)
    assert result.final_states["300"] == AttemptState.COMPLETED_UNVALIDATED
    assert result.all_done is True and result.all_succeeded is True
    assert result.timed_out is False


def test_watch_event_and_callback_shape():
    class TransientBackend:
        def __init__(self):
            self.n = 0

        def squeue(self):
            self.n += 1
            return [JobRecord(job_id="42", slurm_state="RUNNING" if self.n == 1 else "COMPLETED")]

    changes = []
    ev = WatchEvent("42", AttemptState.QUEUED, AttemptState.RUNNING)
    d = ev.as_dict()
    assert d["job_id"] == "42" and d["to"] == "running" and d["from"] == "queued"
    result = watch_jobs(TransientBackend(), ["42"], interval_sec=0, timeout_sec=5,
                        on_state_change=lambda jid, old, new: changes.append((jid, old, new)))
    assert len(changes) == 2
    assert result.as_dict()["results"]["42"] == "completed_unvalidated"

"""FakeSlurmBackend 的公开故障注入/确定性状态机契约。

只通过公共入口（submit/sbatch/squeue_by_token/reconcile_by_token/force_*
等）验证，不访问 FakeJob 内部字段或私有推进器。
"""

from __future__ import annotations

import threading
import uuid

import pytest

from runledger.backends.fake_slurm import (
    FakeSlurmBackend,
    FakeSlurmDuplicateIntent,
    FakeSlurmDuplicateSubmission,
    SlurmState,
)
from runledger.errors import SbatchOutcomeUnknown, SbatchRejected
from runledger.models import AttemptState


@pytest.fixture
def backend():
    return FakeSlurmBackend(latency_sec=0.0, deterministic=True)


def _token() -> str:
    return str(uuid.uuid4())


def test_concurrent_submissions_are_distinct(backend):
    """并发不同 token 的 submit 产生不同作业。"""
    barrier = threading.Barrier(8)
    tokens = [_token() for _ in range(8)]
    job_ids: list[str] = []
    errors: list[BaseException] = []

    def worker(token):
        try:
            barrier.wait(timeout=10)
            job_id, _ = backend.submit("job.sh", token)
            job_ids.append(job_id)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(t,)) for t in tokens]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors
    assert len(set(job_ids)) == 8
    assert backend.sbatch_calls == 8
    assert len(backend.job_ids()) == 8


def test_concurrent_same_token_yields_one_job(backend):
    """同 token 并发提交：一个成功，其余抛重复错误，但只有一个作业。"""
    token = _token()
    barrier = threading.Barrier(6)
    ok_ids: list[str] = []
    duplicates: list[str] = []

    def worker():
        barrier.wait(timeout=10)
        try:
            job_id, _ = backend.submit("job.sh", token)
            ok_ids.append(job_id)
        except FakeSlurmDuplicateSubmission as exc:
            duplicates.append(exc.existing_job_id)

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert len(ok_ids) == 1
    assert len(duplicates) == 5
    assert len(set(ok_ids + duplicates)) == 1
    assert len(backend.job_ids()) == 1


def test_duplicate_token_rejected(backend):
    """默认配置下同 token 第二次提交被明确拒绝。"""
    token = _token()
    job_id, _ = backend.submit("job.sh", token)
    with pytest.raises(FakeSlurmDuplicateSubmission):
        backend.submit("job.sh", token)
    assert len(backend.job_ids()) == 1
    assert backend.reconcile_by_token(token).job_id == job_id


def test_duplicate_token_dedupe_mode_returns_same_job():
    """dedupe_by_token=True 时同 token 返回同一 job_id，不新建作业。"""
    backend = FakeSlurmBackend(latency_sec=0.0, dedupe_by_token=True)
    token = _token()
    first, _ = backend.submit("job.sh", token)
    second, _ = backend.submit("job.sh", token)
    assert first == second
    assert len(backend.job_ids()) == 1

    token2 = _token()
    assert backend.sbatch("job.sh", token2) == backend.sbatch("job.sh", token2)


def test_duplicate_intent_rejected(backend):
    """相同 intent_key 的活跃作业被拒绝（不同于重复 token）。"""
    intent_key = "a" * 16
    backend.submit("job.sh", _token(), intent_key=intent_key)
    with pytest.raises(FakeSlurmDuplicateIntent):
        backend.submit("job.sh", _token(), intent_key=intent_key)


def test_submit_requires_token(backend):
    """缺少 attempt_token 或非法 timeout 的提交被拒绝。"""
    with pytest.raises(ValueError, match="attempt_token"):
        backend.submit("job.sh", "")
    with pytest.raises(ValueError, match="timeout"):
        backend.submit("job.sh", _token(), timeout=-1)


def test_reconcile_zero_one_many_match(backend):
    """token 0/1/多匹配：只有唯一匹配才给出 job_id。"""
    token = _token()
    result = backend.reconcile_by_token(token)
    assert result.matched == 0
    assert result.job_id is None
    assert result.new_state is AttemptState.SUBMISSION_UNKNOWN

    job_id, state = backend.submit("job.sh", token)
    assert state is SlurmState.PENDING
    result = backend.reconcile_by_token(token)
    assert result.matched == 1
    assert result.job_id == job_id
    assert result.new_state is AttemptState.QUEUED

    clone = backend.force_duplicate_token(token)
    result = backend.reconcile_by_token(token)
    assert result.matched == 2
    assert result.new_state is AttemptState.NEEDS_RECONCILE
    assert set(result.job_ids) == {job_id, clone}


def test_squeue_by_token_is_exact(backend):
    """squeue_by_token 精确匹配 comment 中的 token。"""
    token = _token()
    backend.squeue_by_token("") == []
    backend.sbatch("job.sh", token)
    backend.sbatch("job.sh", _token())
    assert len(backend.squeue_by_token(token)) == 1
    assert backend.squeue_by_token(token[:-1]) == []
    assert backend.squeue_by_token("") == []


def test_deterministic_transitions_and_failed_exit(backend):
    """确定性状态机推进 PENDING→RUNNING→终态；非零退出码映射为 FAILED。"""
    job_id, _ = backend.submit("job.sh", _token())
    assert backend.state_of(job_id) == SlurmState.PENDING.value
    assert backend.advance_state_deterministic(job_id) is SlurmState.RUNNING
    assert backend.advance_state_deterministic(job_id) is SlurmState.RUNNING
    backend.set_job_exit_time(job_id, 0.0, exit_code=7)
    assert backend.advance_state_deterministic(job_id) is SlurmState.FAILED


def test_slurm_state_maps_to_attempt_state(backend):
    """PENDING/COMPLETED 的成功映射（其余状态由 mapping 表统一处理）。"""
    ok_token = _token()
    job_id, _ = backend.submit("job.sh", ok_token)
    assert backend.reconcile_by_token(ok_token).new_state is AttemptState.QUEUED
    backend.advance_state_deterministic(job_id)  # RUNNING
    backend.set_job_exit_time(job_id, 0.0, exit_code=0)
    backend.advance_state_deterministic(job_id)  # COMPLETED
    assert backend.reconcile_by_token(ok_token).new_state is AttemptState.COMPLETED_UNVALIDATED


def test_cancel_terminal_and_missing(backend):
    """scancel 对活跃作业返回 True 并置终态；重复/不存在返回 False。"""
    job_id, _ = backend.submit("job.sh", _token())
    assert backend.scancel(job_id) is True
    assert backend.state_of(job_id) == SlurmState.CANCELLED.value
    assert backend.scancel(job_id) is False
    assert backend.scancel("999999") is False


def test_vanish_and_min_job_age(backend):
    """作业消失后 squeue 为空，但通过 token 对账可知它并非从未提交。"""
    token = _token()
    job_id, _ = backend.submit("job.sh", token)
    backend.vanish(job_id)
    assert backend.squeue_by_token(token) == []
    assert backend.is_visible(job_id) is False
    assert backend.reconcile_by_token(token).matched == 0
    # 作业仍被后端记忆（NOT_FOUND ≠ 从未提交），但已从可见队列移除。
    assert job_id in backend.job_ids()


def test_timeout_all_is_outcome_unknown():
    """SBATCH 结果未知（超时）→ SbatchOutcomeUnknown。"""
    backend = FakeSlurmBackend(latency_sec=0.0, timeout_all=True)
    with pytest.raises(SbatchOutcomeUnknown):
        backend.submit("job.sh", _token())


def test_reject_all_is_rejected():
    """Slurm 明确拒绝 → SbatchRejected。"""
    backend = FakeSlurmBackend(latency_sec=0.0, reject_all=True)
    with pytest.raises(SbatchRejected):
        backend.submit("job.sh", _token())


def test_timeout_after_accept_leaves_job():
    """接受后超时：submit 抛未知错误，但作业已在 Slurm 侧存在。"""
    backend = FakeSlurmBackend(latency_sec=0.0, timeout_after_accept=True)
    token = _token()
    with pytest.raises(SbatchOutcomeUnknown):
        backend.submit("job.sh", token)
    assert len(backend.job_ids()) == 1
    assert backend.reconcile_by_token(token).matched == 1


def test_latency_over_timeout_is_unknown():
    """后端延迟超过调用方超时 → SbatchOutcomeUnknown。"""
    backend = FakeSlurmBackend(latency_sec=5.0)
    with pytest.raises(SbatchOutcomeUnknown, match="timed out"):
        backend.submit("job.sh", _token(), timeout=0.0)

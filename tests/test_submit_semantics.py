"""
submit() 语义测试

S1: REJECTED 允许新 attempt；超时（结果未知）禁止自动重提
S2: token 多匹配时保持未知，不择一
S3: sbatch 返回空 job_id 且未抛异常 -> SUBMISSION_UNKNOWN
S4: attempt+token 在调用 sbatch 之前已提交，且 sbatch 期间不持有账本锁
"""

import tempfile
from pathlib import Path

import pytest

from runledger import Intent, ResourceSpec, AttemptState
from runledger.ledger import SlurmJobManagerLedger
from runledger.backends.fake_slurm import FakeSlurmBackend


@pytest.fixture
def temp_db():
    with tempfile.TemporaryDirectory() as tmpdir:
        yield str(Path(tmpdir) / "semantics.db")


def _intent() -> Intent:
    return Intent(command="pw.x < pwscf.in", workdir="/nfs_hdd/2025/gaominliang/semantics_job")


SPEC = ResourceSpec(cpu=1)


@pytest.mark.parametrize("state, action", [
    (None, "create"),
    (AttemptState.REJECTED, "create"),
    (AttemptState.NOT_SUBMITTED, "create"),
    (AttemptState.QUEUED, "reuse"),
    (AttemptState.RUNNING, "reuse"),
    (AttemptState.SUCCEEDED, "reuse"),
    (AttemptState.COMPLETED_UNVALIDATED, "validate"),
    (AttemptState.SUBMISSION_PENDING, "reconcile"),
    (AttemptState.SUBMISSION_UNKNOWN, "reconcile"),
    (AttemptState.NEEDS_RECONCILE, "reconcile"),
    (AttemptState.FAILED, "blocked"),
    (AttemptState.CANCELLED, "blocked"),
    (AttemptState.ARTIFACT_INVALID, "blocked"),
    (AttemptState.TIMEOUT, "blocked"),
    (AttemptState.NODE_FAIL, "blocked"),
    (AttemptState.FINISHED_UNVERIFIED, "validate"),
    (AttemptState.LOST, "resolve"),
])
def test_latest_attempt_after_restart(temp_db, fake_backend, state, action):
    ledger = SlurmJobManagerLedger(temp_db, fake_backend)
    intent = _intent()
    key = ledger.register_intent(intent)
    if state is not None:
        previous = ledger.get_or_create_attempt(key, resource_spec=SPEC)
        if state != AttemptState.SUBMISSION_PENDING:
            ledger.update_attempt_state(
                str(previous.attempt_id), state,
                job_id=None if action in ("create", "reconcile") else "123",
            )
    before = ledger.get_attempt_history(key)
    reopened = SlurmJobManagerLedger(temp_db, fake_backend)
    result = reopened.submit(intent, ResourceSpec(cpu=4), "job.sh")
    history = reopened.get_attempt_history(key)
    created = action == "create"
    assert fake_backend.sbatch_calls == int(created)
    assert len(history) == len(before) + int(created)
    assert history[:len(before)] == before
    assert result.attempt_id == history[-1].attempt_id
    assert result.attempt_token == history[-1].attempt_token
    assert result.state == (AttemptState.QUEUED if created else state)
    assert result.success is (action in ("create", "reuse") and state not in {
        AttemptState.SUBMISSION_PENDING, AttemptState.SUBMISSION_UNKNOWN,
        AttemptState.NEEDS_RECONCILE,
    })
    if result.success:
        if state in (None, AttemptState.REJECTED, AttemptState.NOT_SUBMITTED):
            assert result.job_id == history[-1].job_id and result.job_id
    else:
        assert (state.value in result.error_message) if state not in {
            AttemptState.COMPLETED_UNVALIDATED, AttemptState.FINISHED_UNVERIFIED,
        } else action in result.error_message
        if action != "blocked":
            assert action in result.error_message
    if created:
        assert history[-1].attempt_number == len(history)
        if before:
            assert result.attempt_token != before[0].attempt_token
    expected_latest = history[-1]
    assert reopened.get_or_create_attempt(key).attempt_id == expected_latest.attempt_id
    assert reopened.create_attempt_if_none_active(key, "fp") == (expected_latest, False)
    assert reopened.get_attempt_history(key) == history


# S1a: Slurm 明确拒绝 -> REJECTED，之后允许新 attempt
def test_s1_rejection_allows_new_attempt(temp_db):
    backend = FakeSlurmBackend(latency_sec=0.0, reject_all=True)
    ledger = SlurmJobManagerLedger(temp_db, backend)

    first = ledger.submit(_intent(), SPEC, "job.sh")
    assert first.success is False
    assert first.state == AttemptState.REJECTED
    assert first.job_id is None
    assert backend.sbatch_calls == 1

    backend.reject_all = False
    second = ledger.submit(_intent(), SPEC, "job.sh")

    assert second.success is True
    assert second.state == AttemptState.QUEUED
    assert second.attempt_id != first.attempt_id, "拒绝后应创建新 attempt，不覆盖历史"
    assert backend.sbatch_calls == 2

    history = ledger.get_attempt_history(_intent().intent_key())
    assert len(history) == 2
    assert {a.state for a in history} == {AttemptState.REJECTED, AttemptState.QUEUED}


# S1b: 结果未知（超时）-> 禁止自动重提，即使后端已恢复
def test_s1_timeout_forbids_auto_resubmit(temp_db):
    backend = FakeSlurmBackend(latency_sec=0.0, timeout_all=True)
    ledger = SlurmJobManagerLedger(temp_db, backend)

    first = ledger.submit(_intent(), SPEC, "job.sh")
    assert first.success is False
    assert first.state == AttemptState.SUBMISSION_UNKNOWN
    assert backend.sbatch_calls == 1

    backend.timeout_all = False  # 后端恢复，但账本仍不得自动重提
    ledger = SlurmJobManagerLedger(temp_db, backend)
    second = ledger.submit(_intent(), SPEC, "job.sh")

    assert second.success is False
    assert second.attempt_token == first.attempt_token
    assert second.attempt_id == first.attempt_id
    assert second.state == AttemptState.SUBMISSION_UNKNOWN
    assert backend.sbatch_calls == 1, "SUBMISSION_UNKNOWN 禁止自动重提"
    assert len(ledger.get_attempt_history(_intent().intent_key())) == 1


# S2: 同一 token 多个作业 -> 保持未知，不择一
def test_s2_multi_match_token_stays_unknown(temp_db):
    backend = FakeSlurmBackend(latency_sec=0.0, timeout_after_accept=True)
    ledger = SlurmJobManagerLedger(temp_db, backend)

    first = ledger.submit(_intent(), SPEC, "job.sh")
    assert first.state == AttemptState.SUBMISSION_UNKNOWN

    backend.force_duplicate_token(str(first.attempt_token))
    assert len(backend._get_all_jobs()) == 2

    intent_key = _intent().intent_key()
    rec = ledger.reconcile(intent_key)

    assert rec.matched == 2
    assert rec.job_id is None, "多匹配不得择一"

    first_attempt_id = first.attempt_id
    active = ledger.find_active_attempt(intent_key)
    assert active is not None
    assert active.job_id is None, "多匹配时不应写入任何 job_id"
    assert active.state in (AttemptState.SUBMISSION_UNKNOWN, AttemptState.NEEDS_RECONCILE)
    assert backend.sbatch_calls == 1, "多匹配不得触发再次提交"

    # 对账后真的再调用一次 submit，仍复用同一 attempt 且不重提。
    second = ledger.submit(_intent(), SPEC, "job.sh")
    assert second.attempt_id == first_attempt_id
    assert second.job_id is None
    assert backend.sbatch_calls == 1, "多匹配后重新 submit 不得再次 sbatch"

# S3: sbatch 没抛异常却返回空 job_id -> SUBMISSION_UNKNOWN
class _EmptyJobIdBackend(FakeSlurmBackend):
    def sbatch(self, script_path, attempt_token=None):
        with self._lock:
            self.sbatch_calls += 1
        return None


def test_s3_empty_job_id_maps_to_unknown(temp_db):
    backend = _EmptyJobIdBackend(latency_sec=0.0)
    ledger = SlurmJobManagerLedger(temp_db, backend)

    first = ledger.submit(_intent(), SPEC, "job.sh")

    assert first is not None, "submit() 不得返回 None"
    assert first.success is False
    assert first.state == AttemptState.SUBMISSION_UNKNOWN
    assert first.job_id is None

    active = ledger.find_active_attempt(_intent().intent_key())
    assert active is not None
    assert active.state == AttemptState.SUBMISSION_UNKNOWN, "attempt 不得停留在 SUBMISSION_PENDING"

    again = ledger.submit(_intent(), SPEC, "job.sh")
    assert again.attempt_id == first.attempt_id
    assert backend.sbatch_calls == 1


# S4: sbatch 被调用时，attempt+token 已提交，且账本锁未被持有
class _ProbeBackend(FakeSlurmBackend):
    def __init__(self, other_ledger_getter, intent_key, **kwargs):
        super().__init__(**kwargs)
        self._other_ledger_getter = other_ledger_getter
        self._intent_key = intent_key
        self.seen = None

    def sbatch(self, script_path, attempt_token=None):
        # 用另一个 Ledger 实例（独立连接 + 同一把文件锁）在 sbatch 期间读取。
        # 若提交前未 commit 或持锁等待外部命令，这里会读不到或阻塞到锁超时。
        other = self._other_ledger_getter()
        self.seen = other.find_active_attempt(self._intent_key)
        return super().sbatch(script_path, attempt_token)


def test_s4_attempt_committed_before_sbatch_and_no_lock_held(temp_db):
    intent_key = _intent().intent_key()
    holder = {}
    backend = _ProbeBackend(lambda: holder["other"], intent_key, latency_sec=0.0)
    ledger = SlurmJobManagerLedger(temp_db, backend)
    holder["other"] = SlurmJobManagerLedger(temp_db, FakeSlurmBackend(latency_sec=0.0))

    result = ledger.submit(_intent(), SPEC, "job.sh")

    assert backend.seen is not None, "sbatch 调用时 attempt 必须已对其他连接可见"
    assert backend.seen.state == AttemptState.SUBMISSION_PENDING
    assert backend.seen.job_id is None
    assert str(backend.seen.attempt_token) == str(result.attempt_token)
    assert str(backend.seen.attempt_id) == str(result.attempt_id)
    assert result.success is True

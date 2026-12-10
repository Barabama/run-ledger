"""提交语义与幂等性（公开 API）：submit/register_intent/attempt 历史/并发。

硬契约 1-4 的主断言在 test_fault_injection.py 与 test_submit_semantics.py；
本文件补足重复提交、资源变化复用、并发 attempt 创建与状态历史等用户可观察行为。
"""

from __future__ import annotations

import threading

import pytest

from runledger.ledger import SlurmJobManagerLedger
from runledger.models import AttemptState, ResourceSpec, SubmissionResult


def test_register_intent_is_idempotent(ledger, make_intent):
    """同一意图重复注册得到同一 key，且只产生一条 attempt 记录。"""
    intent = make_intent("echo hi", "/home/u")
    first = ledger.register_intent(intent)
    second = ledger.register_intent(intent)
    assert first == second == intent.intent_key()

    ledger.get_or_create_attempt(first)
    ledger.get_or_create_attempt(second)
    assert len(ledger.get_attempt_history(first)) == 1


def test_attempt_committed_before_sbatch_is_visible_to_other_ledger(temp_db, fake_backend):
    """创建 attempt 后，另一 Ledger 实例立刻可见其 token（提交前已落盘）。"""
    from runledger.models import Intent

    intent = Intent(command="echo hi", workdir="/home/u")
    key = ledger_key = intent.intent_key()
    first = SlurmJobManagerLedger(temp_db, fake_backend)
    first.register_intent(intent)
    attempt, created = first.create_attempt_if_none_active(key, "fp-1")
    assert created is True
    assert attempt.state is AttemptState.SUBMISSION_PENDING
    assert attempt.job_id is None

    second = SlurmJobManagerLedger(temp_db, fake_backend)
    seen = second.find_active_attempt(ledger_key)
    assert seen is not None
    assert seen.attempt_token == attempt.attempt_token
    assert seen.attempt_id == attempt.attempt_id


def test_create_attempt_reuses_active_and_numbers_retries(ledger, make_intent):
    """活跃 attempt 被复用；REJECTED 后可以创建编号递增的新 attempt。"""
    intent = make_intent()
    key = ledger.register_intent(intent)
    first, created_first = ledger.create_attempt_if_none_active(key, "fp-1")
    second, created_second = ledger.create_attempt_if_none_active(key, "fp-2")
    assert created_first is True and created_second is False
    assert second.attempt_id == first.attempt_id
    assert len(ledger.get_attempt_history(key)) == 1

    ledger.update_attempt_state(
        str(first.attempt_id), AttemptState.REJECTED, reason="bad script"
    )
    retried = ledger.get_or_create_attempt(key)
    assert retried.attempt_number == 2
    assert retried.attempt_id != first.attempt_id


def test_unregistered_and_mismatched_intent_rejected(ledger, make_intent):
    """公开入口拒绝未注册的 key 与不匹配的 Intent。"""
    with pytest.raises(ValueError, match="未注册"):
        ledger.get_or_create_attempt("0" * 16)

    intent = make_intent()
    key = ledger.register_intent(intent)
    with pytest.raises(ValueError, match="不匹配"):
        ledger.get_or_create_attempt(key, intent=make_intent("echo other"))


def test_state_history_and_timestamps(ledger, make_intent):
    """状态转换按顺序写入历史；RUNNING/终态打时间戳；非终态不能 close。"""
    intent = make_intent()
    key = ledger.register_intent(intent)
    attempt, _ = ledger.create_attempt_if_none_active(key, "fp")
    attempt_id = str(attempt.attempt_id)

    assert ledger.update_attempt_state(attempt_id, AttemptState.SUBMISSION_UNKNOWN)
    assert ledger.update_attempt_state(attempt_id, AttemptState.QUEUED, job_id="1234")
    assert ledger.update_attempt_state(attempt_id, AttemptState.RUNNING)
    running = ledger.get_attempt_history(key)[0]
    assert running.started_at is not None and running.exited_at is None

    assert ledger.update_attempt_state(attempt_id, AttemptState.SUCCEEDED, exit_code=0)
    states = [row["state"] for row in ledger.get_state_history(attempt_id)]
    assert states == [
        "submission_pending",
        "submission_unknown",
        "queued",
        "running",
        "succeeded",
    ]
    finished = ledger.get_attempt_history(key)[0]
    assert finished.exited_at is not None

    other, _ = ledger.create_attempt_if_none_active(
        ledger.register_intent(make_intent("echo other")), "fp-other"
    )
    with pytest.raises(ValueError, match="终态"):
        ledger.close_attempt(str(other.attempt_id), AttemptState.RUNNING)


def test_active_attempt_lookup_follows_terminal_states(ledger, make_intent):
    """find_active_attempt 跟随 attempt 的活跃/终态变化。"""
    intent = make_intent()
    key = ledger.register_intent(intent)
    assert ledger.find_active_attempt(key) is None
    attempt, _ = ledger.create_attempt_if_none_active(key, "fp")
    assert ledger.find_active_attempt(key).attempt_id == attempt.attempt_id
    ledger.update_attempt_state(str(attempt.attempt_id), AttemptState.FAILED, exit_code=1)
    assert ledger.find_active_attempt(key) is None


def test_duplicate_submit_reuses_attempt(ledger, make_intent, script_path):
    """同一意图第二次 submit 复用同一 attempt 与 job，不再调用 sbatch。"""
    intent = make_intent("python run.py", "/home/u/proj")
    spec = ResourceSpec(cpu=2)

    first = ledger.submit(intent, spec, script_path)
    assert isinstance(first, SubmissionResult)
    assert first.success is True
    assert first.state is AttemptState.QUEUED
    assert ledger.backend.sbatch_calls == 1

    second = ledger.submit(intent, spec, script_path)
    assert second.success is True
    assert second.attempt_id == first.attempt_id
    assert second.job_id == first.job_id
    assert ledger.backend.sbatch_calls == 1


def test_different_resources_same_intent_reuse_attempt(ledger, make_intent, script_path):
    """资源变化不改变 intent_key：两次 submit 复用 attempt 且只 sbatch 一次。"""
    intent = make_intent()
    ledger.submit(intent, ResourceSpec(cpu=1), script_path)
    ledger.submit(intent, ResourceSpec(cpu=16), script_path)
    assert ledger.backend.sbatch_calls == 1
    assert len(ledger.get_attempt_history(intent.intent_key())) == 1


def test_concurrent_creates_yield_one_attempt(ledger, make_intent):
    """8 线程竞争创建 attempt：只有一个真正创建，其余复用。"""
    intent = make_intent()
    key = ledger.register_intent(intent)
    barrier = threading.Barrier(8)
    results: list = []
    errors: list = []

    def worker():
        try:
            barrier.wait(timeout=10)
            attempt, created = ledger.create_attempt_if_none_active(key, "fp")
            results.append((attempt.attempt_id, created))
        except BaseException as exc:  # noqa: BLE001 - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors
    assert len(results) == 8
    assert sum(1 for _, created in results if created) == 1
    assert len({attempt_id for attempt_id, _ in results}) == 1
    assert len(ledger.get_attempt_history(key)) == 1


def test_concurrent_state_updates_are_serialised(ledger, make_intent):
    """并行状态写入不丢历史记录。"""
    intent = make_intent()
    key = ledger.register_intent(intent)
    attempt, _ = ledger.create_attempt_if_none_active(key, "fp")
    attempt_id = str(attempt.attempt_id)
    barrier = threading.Barrier(6)
    errors: list = []

    def worker(state: AttemptState):
        try:
            barrier.wait(timeout=10)
            ledger.update_attempt_state(attempt_id, state)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    states = [
        AttemptState.QUEUED,
        AttemptState.RUNNING,
        AttemptState.SUCCEEDED,
        AttemptState.COMPLETED_UNVALIDATED,
        AttemptState.FINISHED_UNVERIFIED,
        AttemptState.NEEDS_RECONCILE,
    ]
    threads = [threading.Thread(target=worker, args=(s,)) for s in states]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors
    assert len(ledger.get_state_history(attempt_id)) == 7


def test_reopen_sees_committed_rows(db_path, fake_backend, make_intent):
    """新 Ledger 实例从同一数据库读到已提交的状态与 job_id。"""
    first = SlurmJobManagerLedger(db_path, fake_backend)
    intent = make_intent()
    key = first.register_intent(intent)
    attempt, _ = first.create_attempt_if_none_active(key, "fp")
    first.update_attempt_state(str(attempt.attempt_id), AttemptState.QUEUED, job_id="9")

    second = SlurmJobManagerLedger(db_path, fake_backend)
    history = second.get_attempt_history(key)
    assert len(history) == 1
    assert history[0].job_id == "9"
    assert history[0].state is AttemptState.QUEUED


def test_changed_acceptance_criteria_reuse_attempt_and_do_not_resubmit(ledger, make_intent, script_path):
    """改 expected_artifacts 不产生新 intent，也不重复 sbatch；产物按 attempt 记录。"""
    from runledger.models import Artifact

    first_intent = make_intent(expected_artifacts=[Artifact("out", "*.out")])
    second_intent = make_intent(expected_artifacts=[Artifact("log", "*.log")])
    assert first_intent.intent_key() == second_intent.intent_key()

    first = ledger.submit(first_intent, ResourceSpec(), script_path)
    again = ledger.submit(second_intent, ResourceSpec(), script_path)

    assert again.attempt_id == first.attempt_id
    assert ledger.backend.sbatch_calls == 1
    recorded = ledger.get_artifacts(str(first.attempt_id))
    assert [a["name"] for a in recorded] == ["out"]

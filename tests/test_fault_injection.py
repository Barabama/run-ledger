"""
故障注入验收测试（开放 MCP 写操作之前的首批门槛）

F1: 并发提交同一 intent，只调用一次 sbatch
F2: Slurm 已接受但客户端收不到 job_id（SSH 断线），按 token 唯一找回
F3: 作业从队列消失且无回执 -> 保持 SUBMISSION_UNKNOWN，不判完成、不重提
"""

import tempfile
import threading
from pathlib import Path

import pytest

from runledger import Intent, ResourceSpec, AttemptState
from runledger.ledger import SlurmJobManagerLedger
from runledger.backends.fake_slurm import FakeSlurmBackend


@pytest.fixture
def temp_db():
    with tempfile.TemporaryDirectory() as tmpdir:
        yield str(Path(tmpdir) / "fault.db")


def _intent() -> Intent:
    return Intent(command="pw.x < pwscf.in", workdir="/nfs_hdd/2025/gaominliang/fault_job")


# F1: 并发提交同一 intent，只调用一次 sbatch
def test_f1_concurrent_submit_calls_sbatch_once(temp_db):
    backend = FakeSlurmBackend(latency_sec=0.05)
    ledger = SlurmJobManagerLedger(temp_db, backend)
    spec = ResourceSpec(cpu=1)

    results = []
    errors = []
    barrier = threading.Barrier(8)

    def worker():
        try:
            barrier.wait()
            results.append(ledger.submit(_intent(), spec, "job.sh"))
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"并发提交不应抛异常：{errors}"
    assert len(results) == 8
    assert backend.sbatch_calls == 1, f"sbatch 应只调用一次，实际 {backend.sbatch_calls}"
    assert len({r.attempt_id for r in results}) == 1, "所有请求应指向同一个 attempt"
    assert len(backend._get_all_jobs()) == 1


# F2: sbatch 已被接受但客户端超时，按 token 唯一找回 job_id
def test_f2_accepted_but_response_lost_recovered_by_token(temp_db):
    backend = FakeSlurmBackend(latency_sec=0.0, timeout_after_accept=True)
    ledger = SlurmJobManagerLedger(temp_db, backend)

    result = ledger.submit(_intent(), ResourceSpec(cpu=1), "job.sh")

    assert result.success is False
    assert result.state == AttemptState.SUBMISSION_UNKNOWN
    assert result.job_id is None
    assert backend.sbatch_calls == 1
    jobs = backend._get_all_jobs()
    assert len(jobs) == 1, "Slurm 侧实际已接受了作业"

    intent_key = _intent().intent_key()
    rec = ledger.reconcile(intent_key)

    assert rec.matched == 1
    assert rec.job_id == next(iter(jobs))
    active = ledger.find_active_attempt(intent_key)
    assert active is not None
    assert active.job_id == rec.job_id
    assert active.state != AttemptState.SUBMISSION_UNKNOWN
    assert backend.sbatch_calls == 1, "对账不应触发重新提交"


# F3: 作业从队列消失且无回执 -> 保持未知
def test_f3_vanished_job_stays_unknown_and_not_resubmitted(temp_db):
    backend = FakeSlurmBackend(latency_sec=0.0, timeout_after_accept=True)
    ledger = SlurmJobManagerLedger(temp_db, backend)
    spec = ResourceSpec(cpu=1)

    first = ledger.submit(_intent(), spec, "job.sh")
    assert first.state == AttemptState.SUBMISSION_UNKNOWN

    job_id = next(iter(backend._get_all_jobs()))
    backend.vanish(job_id)  # 模拟超过 MinJobAge 且无 sacct

    intent_key = _intent().intent_key()
    rec = ledger.reconcile(intent_key)
    assert rec.matched == 0

    active = ledger.find_active_attempt(intent_key)
    assert active is not None
    assert active.state == AttemptState.SUBMISSION_UNKNOWN, "查不到作业不等于未提交或已完成"

    # 再次提交同一 intent：必须返回原 attempt，不得再调用 sbatch
    again = ledger.submit(_intent(), spec, "job.sh")
    assert again.attempt_id == first.attempt_id
    assert backend.sbatch_calls == 1, "SUBMISSION_UNKNOWN 禁止自动重提"

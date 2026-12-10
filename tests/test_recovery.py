"""对账与恢复（公开 API）：token 找回、零/多匹配、作业消失、SSH 超时。

跨 Ledger 实例模拟进程重启；strict xfail 对应尚未实现的回执回退特性。
"""

from __future__ import annotations

import os
import json
import subprocess
from pathlib import Path

import pytest

from runledger.backends.ssh import SSHBackend
from runledger.ledger import SlurmJobManagerLedger
from runledger.models import AttemptState, Intent, ResourceSpec


class FakeRunner:
    """替换 runledger.backends.ssh.subprocess.run 的最小桩。"""

    def __init__(self):
        self.calls = []
        self.error = None

    def __call__(self, cmd, input=None, capture_output=None, text=None, timeout=None, encoding=None, errors=None, universal_newlines=None):
        self.calls.append({"cmd": list(cmd), "timeout": timeout})
        if self.error is not None:
            raise self.error
        return subprocess.CompletedProcess(cmd, 1, "", "boom")


def _intent() -> Intent:
    return Intent(command="python run.py", workdir="/home/u/proj")


def test_reconcile_after_unknown_adopts_job(ledger, make_intent, script_path):
    """接受后丢响应 → SUBMISSION_UNKNOWN → 按 token 找回 job_id，不重提。"""
    backend = ledger.backend
    backend.timeout_after_accept = True
    intent = make_intent()
    result = ledger.submit(intent, ResourceSpec(), script_path)
    assert result.state is AttemptState.SUBMISSION_UNKNOWN
    assert len(backend.job_ids()) == 1

    reconciled = ledger.reconcile(intent.intent_key())
    assert reconciled.matched == 1
    assert reconciled.job_id == backend.job_ids()[0]
    active = ledger.find_active_attempt(intent.intent_key())
    assert active.job_id == reconciled.job_id
    assert backend.sbatch_calls == 1


def test_reconciliation_lookup_by_token(ledger, make_intent, script_path):
    """reconciliation_lookup 按 token 找回 attempt；空/未知 token 返回 None。"""
    intent = make_intent()
    ledger.submit(intent, ResourceSpec(), script_path)
    attempt = ledger.find_active_attempt(intent.intent_key())

    found = ledger.reconciliation_lookup(str(attempt.attempt_token))
    assert found is not None
    assert found.attempt_id == attempt.attempt_id
    assert ledger.reconciliation_lookup("") is None
    assert ledger.reconciliation_lookup("0" * 16) is None


def test_restart_reconcile_recovers_job_id(db_path, fake_backend, make_intent, script_path):
    """进程重启后新 Ledger 读同一 DB，按 token 找回丢失的 job_id。"""
    fake_backend.timeout_after_accept = True
    first = SlurmJobManagerLedger(db_path, fake_backend)
    intent = make_intent()
    first.submit(intent, ResourceSpec(), script_path)
    assert fake_backend.sbatch_calls == 1
    accepted_job = fake_backend.job_ids()[0]

    second = SlurmJobManagerLedger(db_path, fake_backend)
    pending = second.find_active_attempt(intent.intent_key())
    assert pending.job_id is None
    assert pending.state is AttemptState.SUBMISSION_UNKNOWN

    reconciled = second.reconcile(intent.intent_key())
    assert reconciled.matched == 1
    assert reconciled.job_id == accepted_job
    recovered = second.find_active_attempt(intent.intent_key())
    assert recovered.job_id == accepted_job
    assert recovered.state is AttemptState.QUEUED
    assert fake_backend.sbatch_calls == 1


def test_reconcile_without_active_attempt(ledger, make_intent):
    """无活跃 attempt 时 reconcile 返回零匹配且不报错。"""
    intent = make_intent()
    ledger.register_intent(intent)
    result = ledger.reconcile(intent.intent_key())
    assert result.matched == 0
    assert result.new_state is AttemptState.SUBMISSION_UNKNOWN
    assert "活跃" in result.message


def test_multi_match_from_queued_needs_reconcile(ledger, make_intent, script_path):
    """已取得 job_id 的 QUEUED attempt 遇到 token 多匹配 → NEEDS_RECONCILE。

    账本读回的状态必须与 reconcile() 返回值一致，并保留原 job_id 作为证据。
    """
    backend = ledger.backend
    intent = make_intent()
    first = ledger.submit(intent, ResourceSpec(), script_path)
    assert first.state is AttemptState.QUEUED

    token = str(ledger.find_active_attempt(intent.intent_key()).attempt_token)
    backend.force_duplicate_token(token)
    rec = ledger.reconcile(intent.intent_key())
    assert rec.matched == 2
    assert rec.new_state is AttemptState.NEEDS_RECONCILE
    assert len(rec.job_ids) == 2

    # 账本与返回值一致；原 job_id 保留，不择一
    active = ledger.find_active_attempt(intent.intent_key())
    assert active.state is AttemptState.NEEDS_RECONCILE
    assert active.job_id == first.job_id

    # 再次 submit 也不得触发第二次 sbatch
    again = ledger.submit(intent, ResourceSpec(), script_path)
    assert again.attempt_id == first.attempt_id
    assert backend.sbatch_calls == 1


def test_vanished_job_from_unknown_stays_unknown(ledger, make_intent, script_path):
    """接受后丢响应 + 作业从队列消失 → 仍为 UNKNOWN，不判完成、不重提。"""
    backend = ledger.backend
    backend.timeout_after_accept = True
    intent = make_intent()
    first = ledger.submit(intent, ResourceSpec(), script_path)
    assert first.state is AttemptState.SUBMISSION_UNKNOWN

    backend.vanish(backend.job_ids()[0])
    rec = ledger.reconcile(intent.intent_key())
    assert rec.matched == 0
    active = ledger.find_active_attempt(intent.intent_key())
    assert active.state is AttemptState.SUBMISSION_UNKNOWN
    again = ledger.submit(intent, ResourceSpec(), script_path)
    assert again.attempt_id == first.attempt_id
    assert backend.sbatch_calls == 1


def test_vanished_queued_job_not_resubmitted(ledger, make_intent, script_path):
    """已 QUEUED 的作业消失后 reconcile 不得触发新 sbatch。"""
    backend = ledger.backend
    intent = make_intent()
    ledger.submit(intent, ResourceSpec(), script_path)
    backend.vanish(ledger.find_active_attempt(intent.intent_key()).job_id)
    ledger.reconcile(intent.intent_key())
    assert backend.sbatch_calls == 1


def test_vanished_job_reconcile_by_token_reports_zero_match(ledger, make_intent, script_path):
    """作业完成并被 MinJobAge 清除后，按 token 对账零匹配且仍为 UNKNOWN。"""
    backend = ledger.backend
    intent = make_intent()
    submitted = ledger.submit(intent, ResourceSpec(), script_path)
    job_id = submitted.job_id
    assert job_id is not None
    backend.advance_state_deterministic(job_id)
    backend.set_job_exit_time(job_id, 0.0, exit_code=0)
    backend.advance_state_deterministic(job_id)
    backend.simulate_min_job_age()
    assert backend.is_visible(job_id) is False

    token = str(ledger.find_active_attempt(intent.intent_key()).attempt_token)
    result = backend.reconcile_by_token(token)
    assert result.matched == 0
    assert result.new_state is AttemptState.SUBMISSION_UNKNOWN


@pytest.mark.xfail(
    strict=True,
    reason=(
        "receipt fallback has no implementation in runledger yet; "
        "documented in docs/planning/08-ssh-and-local-backend.md "
        "(NOT_FOUND + exit receipt -> FINISHED_UNVERIFIED, no receipt -> LOST)"
    ),
)
def test_receipt_fallback_marks_finished_unverified(tmp_path, fake_backend):
    """NOT_FOUND + exit receipt → FINISHED_UNVERIFIED（尚未实现的特性）。

    按 08 号设计文档 §4 在临时工作目录真实写入 ``.runledger/<attempt_id>/
    receipt.exited.json``（路径相对 workdir），再从 ``get_attempt_history``
    检查终态；strict xfail 保证特性落地后此用例转为失败以便更新契约。
    """
    # Windows 上的 POSIX 绝对路径写法（//?/C:/...）：Intent 按 POSIX 语义
    # 校验通过，pathlib 也能把它解析回同一个真实目录。
    if os.name == "nt":  # Windows 的 POSIX 路径需走 \?\ 前缀
        workdir = "//?/" + tmp_path.as_posix() + "/work"
    else:
        workdir = str(tmp_path / "work")
    receipt_dir = Path(workdir) / ".runledger"
    receipt_dir.mkdir(parents=True, exist_ok=True)

    db_path = str(tmp_path / "ledger.db")
    ledger = SlurmJobManagerLedger(db_path, fake_backend)
    intent = Intent(command="python run.py", workdir=workdir)
    submitted = ledger.submit(intent, ResourceSpec(), "job.sh")
    job_id = submitted.job_id

    attempt = ledger.find_active_attempt(intent.intent_key())
    assert attempt is not None
    # 作业脚本会在退出时写这个回执；当前实现尚无人读取它。
    receipt_path = receipt_dir / str(attempt.attempt_id) / "receipt.exited.json"
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    receipt = {"event_type": "exited", "exit_code": 0, "slurm_job_id": job_id}
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    assert json.loads(receipt_path.read_text(encoding="utf-8")) == receipt

    fake_backend.advance_state_deterministic(job_id)  # RUNNING
    fake_backend.set_job_exit_time(job_id, 0.0, exit_code=0)
    fake_backend.advance_state_deterministic(job_id)  # COMPLETED
    fake_backend.simulate_min_job_age()

    ledger.reconcile(intent.intent_key())
    final = ledger.get_attempt_history(intent.intent_key())[0]
    assert final.state is AttemptState.FINISHED_UNVERIFIED


def test_ssh_timeout_in_recovery_does_not_lose_attempt(monkeypatch, db_path):
    """SSH 传输超时后 attempt 仍持久且为 UNKNOWN，可后续恢复。"""
    runner = FakeRunner()
    runner.error = subprocess.TimeoutExpired(cmd="ssh", timeout=1)
    monkeypatch.setattr("runledger.backends.ssh.subprocess.run", runner)

    ssh = SSHBackend(host="429pro", user="mcmf429")
    ledger = SlurmJobManagerLedger(db_path, ssh)
    intent = _intent()
    result = ledger.submit(intent, ResourceSpec(), "/remote/job.sh")

    assert result.success is False
    assert result.state is AttemptState.SUBMISSION_UNKNOWN
    attempt = ledger.find_active_attempt(intent.intent_key())
    assert attempt is not None
    assert attempt.state is AttemptState.SUBMISSION_UNKNOWN

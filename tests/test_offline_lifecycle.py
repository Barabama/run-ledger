"""跨入口故障回放：CLI / RunService → SSHBackend → 真实 helper.handle_request（模拟 _run）。

验证 0.1.0 统一服务在 ``helper`` 模式下仍保持原有的 token 认领保护和故障恢复语义。
"""

from __future__ import annotations

import json
import subprocess
import uuid

import pytest

from runledger import helper
from runledger.config import ClusterConfig, Config
from runledger.service import RunService, RunServiceError
from runledger.backends.fake_slurm import FakeSlurmBackend
from runledger.models import Intent, ResourceSpec


@pytest.mark.parametrize("outcome", ["accepted", "timeout", "response_lost", "write_failure"])
def test_helper_mode_cross_entry_fault_replay(tmp_path, monkeypatch, outcome):
    ledger_path = tmp_path / "remote" / "helper_ledger.json"
    profiles = {
        "chosen": ClusterConfig(
            "chosen", host="chosen.invalid", mode="helper",
            ledger_path=str(ledger_path), helper_command="python3 -m runledger.helper",
        )
    }
    config = Config(profiles, default_cluster="chosen")
    token = str(uuid.uuid4())

    submitted = []
    requests = []

    def scheduler(command, timeout):
        submitted.append(list(command))
        if outcome == "timeout":
            raise subprocess.TimeoutExpired(command, timeout)
        if outcome == "write_failure":
            def fail_write(path, data):
                raise OSError("disk full")
            monkeypatch.setattr(helper, "_write_ledger", fail_write)
        return subprocess.CompletedProcess(command, 0, "42\n", "")

    def fake_ssh_runner(command, **kwargs):
        assert command[-2] == "chosen.invalid"
        req = json.loads(kwargs["input"])
        assert req["ledger_path"] == str(ledger_path)
        requests.append(req)
        response = helper.handle_request(request=req)
        if outcome == "response_lost" and len(requests) == 1:
            raise subprocess.TimeoutExpired(command, kwargs.get("timeout", 10))
        return subprocess.CompletedProcess(command, 0, json.dumps(response), "")

    monkeypatch.setattr(helper, "_run", scheduler)
    monkeypatch.setattr("runledger.backends.ssh.subprocess.run", fake_ssh_runner)

    svc = RunService(config=config, db_path=tmp_path / "local.db")
    script = "#!/bin/bash\necho lifecycle\n"
    remote_workdir = "/tmp/remote-work"

    if outcome == "accepted":
        res1 = svc.submit(job_script=script, workdir=remote_workdir, cluster="chosen", caller="test")
        assert res1["state"] == "queued" and res1["job_id"] == "42"
        assert len(submitted) == 1
        # 同一 intent 再次提交 → 本地账本复用，连 helper RPC 都不再触发 sbatch
        res2 = svc.submit(job_script=script, workdir=remote_workdir, cluster="chosen", caller="test")
        assert res2["attempt_id"] == res1["attempt_id"] and res2["outcome"] == "reused"
        assert len(submitted) == 1
    else:
        res1 = svc.submit(job_script=script, workdir=remote_workdir, cluster="chosen", caller="test")
        assert res1["state"] == "submission_unknown" and res1["needs_reconcile"] is True
        # 对未决状态再次提交：被本地账本原子阻止，不会再次触发远端 sbatch
        res2 = svc.submit(job_script=script, workdir=remote_workdir, cluster="chosen", caller="test")
        assert res2["success"] is False and res2["attempt_id"] == res1["attempt_id"]
        assert len(submitted) == 1, f"未决状态绝不二次 sbatch（实际 {len(submitted)} 次）"
        if outcome == "write_failure":
            # 回归：sbatch 返回了 job_id=42 但远端账本落盘失败 → 必须保持未决并保留候选 job_id，
            # 不得把 SUBMISSION_UNKNOWN 改写成 QUEUED；恢复磁盘后 reconcile 按已知 job_id 找回。
            assert res1["job_id"] == "42" and res1["state"] == "submission_unknown"
            monkeypatch.undo()
            monkeypatch.setattr(helper, "_run", scheduler)
            monkeypatch.setattr("runledger.backends.ssh.subprocess.run", fake_ssh_runner)
            rec = svc.reconcile(attempt_id=str(res1["attempt_id"]), cluster="chosen")
            assert str(rec["job_id"]) == "42"
            assert rec["state"] != "not_submitted"


def test_legacy_python_api_still_works_with_0_2_x_deprecation_warnings(tmp_path, script_path):
    """Q5 契约：旧 Python API 签名保留可用，且发出明确的 0.2.x 废弃警告。"""
    from runledger.ledger import SlurmJobManagerLedger

    backend = FakeSlurmBackend(latency_sec=0.0)
    ledger = SlurmJobManagerLedger(str(tmp_path / "legacy.db"), backend)
    intent = Intent(command="echo legacy", workdir="/tmp/legacy")

    with pytest.warns(DeprecationWarning, match="0.2.x"):
        res1 = ledger.submit(intent, ResourceSpec(cpu=1), script_path)
    assert res1.success is True
    with pytest.warns(DeprecationWarning, match="0.2.x"):
        res2 = ledger.submit(intent, ResourceSpec(cpu=2), script_path)
    assert res2.attempt_id == res1.attempt_id
    assert backend.sbatch_calls == 1

    with pytest.warns(DeprecationWarning, match="0.2.x"):
        a1 = ledger.get_or_create_attempt(intent.intent_key())
    assert str(a1.attempt_id) == str(res1.attempt_id)


def test_helper_mode_artifacts_checked_on_remote_not_local_cwd(tmp_path, monkeypatch):
    """外部契约：helper 模式下 validate 必须在远端机器检查产物，不能查本机当前目录而误报 LOST。"""
    from runledger.models import Artifact, AttemptState

    # 模拟“远端文件系统”目录：只在 fake ssh 的 helper 进程视角下可见
    remote_fs = tmp_path / "remote-only-fs"
    remote_fs.mkdir()
    helper_ledger = tmp_path / "remote" / "helper_ledger.json"

    cfg = Config({
        "h": ClusterConfig("h", host="h.invalid", mode="helper", ledger_path=str(helper_ledger), helper_command="python3 -m runledger.helper"),
    }, default_cluster="h")
    local_cwd = tmp_path / "client-cwd"
    local_cwd.mkdir()
    monkeypatch.chdir(local_cwd)
    # 确认本机 client cwd 下没有 result.out
    assert not (local_cwd / "result.out").exists()

    def fake_ssh_runner(command, **kwargs):
        req = json.loads(kwargs["input"])
        if req.get("action") == "artifacts" and req.get("workdir") == "/remote/path":
            # 模拟在远端机器上执行：workdir 映射到真实的 remote_fs
            req["workdir"] = str(remote_fs)
        resp = helper.handle_request(request=req)
        return subprocess.CompletedProcess(command, 0, json.dumps(resp), "")

    monkeypatch.setattr("runledger.backends.ssh.subprocess.run", fake_ssh_runner)
    svc = RunService(config=cfg, db_path=str(tmp_path / "local.db"))
    ledger = svc.ledger_for("h")
    intent = Intent(command="echo hi > result.out", workdir="/remote/path", expected_artifacts=[Artifact(name="out", path_pattern="result.out")])
    key = ledger.register_intent(intent)
    att = ledger.claim_with_approval(key, "fp-test")[0]
    aid = str(att.attempt_id)
    ledger.record_artifacts(aid, intent.expected_artifacts)
    ledger.update_observation(aid, AttemptState.QUEUED, job_id="555")
    ledger.update_observation(aid, AttemptState.FINISHED_UNVERIFIED, exit_code=0)

    # 远端还没有产物 → LOST（说明确实去远端查了，而不是查本机 cwd 或其他目录）
    v1 = svc.validate(aid, cluster="h")
    assert v1["state"] == "artifact_invalid" and v1["artifact_state"] == "INVALID"
    assert v1["artifacts"][0]["validation_state"] == "lost"

    # 在远端文件系统生成非空产物 → 验收通过（本机 client cwd 依然没有该文件）
    (remote_fs / "result.out").write_text("energy=-1.0\n", encoding="utf-8")
    v2 = svc.validate(aid, cluster="h")
    assert v2["state"] == "succeeded" and v2["artifact_state"] == "VALID"
    assert not (local_cwd / "result.out").exists()

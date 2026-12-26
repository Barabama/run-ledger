"""SSHBackend + helper 的黑盒契约：全部通过 mock 传输，绝不连接真实集群。

覆盖：submit/reconcile 的 JSON 协议、returncode→Rejected/Unknown 映射、
helper error_kind 协议、参数/注入防护、重复 token 不重提、CLI 入口。
"""

from __future__ import annotations

import json
import subprocess
import uuid
from pathlib import Path
from typing import Any

import pytest

from runledger import helper as helper_mod
from runledger.backends.ssh import (
    HelperError,
    SSHBackend,
    SSHConnectionError,
    SSHProtocolError,
    SSHTimeoutError,
    attempt_id_for_token,
)
from runledger.errors import SbatchOutcomeUnknown, SbatchRejected
from runledger.models import AttemptState


class FakeRunner:
    """替换 subprocess.run；记录 argv 与 request，返回受控响应。"""

    def __init__(self):
        self.calls: list[dict[str, Any]] = []
        self.request: dict | None = None
        self.error: BaseException | None = None
        self.stdout = ""
        self.stderr = ""
        self.returncode = 0

    def succeed(self, **fields):
        self.stdout = json.dumps({"success": True, **fields})
        self.returncode = 0
        return self

    def fail(self, error: str, error_kind: str = "unknown", **fields):
        self.stdout = json.dumps(
            {"success": False, "error": error, "error_kind": error_kind, **fields}
        )
        self.returncode = 0
        return self

    def __call__(
        self, cmd, input=None, capture_output=None, text=None, timeout=None, encoding=None, errors=None, universal_newlines=None
    ):
        self.calls.append({"cmd": list(cmd), "timeout": timeout})
        if input is not None:
            self.request = json.loads(input)
        if self.error is not None:
            raise self.error
        return subprocess.CompletedProcess(cmd, self.returncode, self.stdout, self.stderr)


@pytest.fixture
def runner(monkeypatch):
    """每个测试都激活 SSH mock，避免本地拒绝逻辑回归时误连真实主机。"""
    fake = FakeRunner()
    monkeypatch.setattr("runledger.backends.ssh.subprocess.run", fake)
    return fake


@pytest.fixture
def ssh_backend():
    return SSHBackend(host="hpc.example.edu", user="researcher")


@pytest.fixture
def ledger_path(tmp_path):
    return tmp_path / "helper_ledger.json"


# ---------------------------------------------------------------------------
# SSHBackend submit / reconcile
# ---------------------------------------------------------------------------


def test_submit_sends_script_token_and_ssh_options(ssh_backend, runner):
    """submit 通过 BatchMode ssh 发送脚本与 token，并带提交超时。"""
    token = uuid.uuid4()
    runner.succeed(job_id="1234", state="QUEUED", attempt_id=str(uuid.uuid4()))
    result = ssh_backend.submit("#!/bin/bash\necho hi\n", token)

    assert result.success is True
    assert result.job_id == "1234"
    assert result.state is AttemptState.QUEUED
    assert result.attempt_token == token
    assert runner.request["action"] == "submit"
    assert runner.request["token"] == str(token)
    assert "echo hi" in runner.request["script"]
    cmd = runner.calls[0]["cmd"]
    assert cmd[0] == "ssh"
    assert "BatchMode=yes" in cmd
    assert cmd[-2] == "researcher@hpc.example.edu"
    assert runner.calls[0]["timeout"] == ssh_backend.submit_timeout_sec


def test_submit_rejection_maps_to_rejected(ssh_backend, runner):
    """helper 明确 error_kind=rejected → REJECTED。"""
    runner.fail("quota exceeded", "rejected", state="REJECTED")
    result = ssh_backend.submit("#!/bin/bash\n", uuid.uuid4())
    assert result.success is False
    assert result.state is AttemptState.REJECTED
    assert "quota" in (result.error_message or "")


def test_submit_timeout_maps_to_unknown(ssh_backend, runner):
    """ssh 超时 → SUBMISSION_UNKNOWN（绝不 REJECTED），attempt_id 可推导。"""
    token = uuid.uuid4()
    runner.error = subprocess.TimeoutExpired(cmd="ssh", timeout=1)
    result = ssh_backend.submit("#!/bin/bash\n", token)
    assert result.success is False
    assert result.state is AttemptState.SUBMISSION_UNKNOWN
    assert result.job_id is None
    assert result.attempt_id == attempt_id_for_token(token)


def test_submit_connection_failure_maps_to_unknown(ssh_backend, runner):
    """ssh exit 255 连接失败 → SUBMISSION_UNKNOWN。"""
    runner.returncode = 255
    runner.stderr = "Permission denied (publickey)."
    result = ssh_backend.submit("#!/bin/bash\n", uuid.uuid4())
    assert result.success is False
    assert result.state is AttemptState.SUBMISSION_UNKNOWN
    assert "Permission denied" in (result.error_message or "")


def test_submit_banner_before_json(ssh_backend, runner):
    """登录 banner 不影响 JSON 解析。"""
    token = uuid.uuid4()
    runner.stdout = (
        "Welcome\nLast login: today\n"
        + json.dumps({"success": True, "job_id": "99", "state": "QUEUED"})
    )
    assert ssh_backend.submit("#!/bin/bash\n", token).job_id == "99"


def test_submit_garbage_output_is_unknown(ssh_backend, runner):
    """无法解析的 stdout → SUBMISSION_UNKNOWN 而非成功。"""
    runner.stdout = "not json at all"
    assert ssh_backend.submit("#!/bin/bash\n", uuid.uuid4()).state is AttemptState.SUBMISSION_UNKNOWN


def test_submit_empty_job_id_is_unknown(ssh_backend, runner):
    """成功响应缺 job_id → SUBMISSION_UNKNOWN。"""
    runner.succeed(state="QUEUED")
    result = ssh_backend.submit("#!/bin/bash\n", uuid.uuid4())
    assert result.success is False
    assert result.state is AttemptState.SUBMISSION_UNKNOWN


def test_submit_duplicate_response_stays_rejected(ssh_backend, runner):
    """helper duplicate 响应保持 REJECTED，不伪装成成功。"""
    runner.stdout = json.dumps(
        {
            "success": True,
            "duplicate": True,
            "job_id": None,
            "state": "REJECTED",
            "attempt_id": str(uuid.uuid4()),
        }
    )
    result = ssh_backend.submit("#!/bin/bash\n", uuid.uuid4())
    assert result.success is False
    assert result.state is AttemptState.REJECTED


def test_submit_validates_inputs_locally(ssh_backend, runner):
    """空白脚本与非法 token 在本地拒绝，不发 ssh。"""
    with pytest.raises(ValueError):
        ssh_backend.submit("   \n", uuid.uuid4())
    with pytest.raises(ValueError, match="UUID"):
        ssh_backend.submit("#!/bin/bash\n", "not-a-uuid")
    assert runner.calls == []


def test_reconcile_zero_one_many(ssh_backend, runner):
    """reconcile 正确解析 0/1/多匹配 JSON。"""
    token = uuid.uuid4()
    runner.succeed(matched=0, job_ids=[], state="SUBMISSION_UNKNOWN")
    zero = ssh_backend.reconcile(token)
    assert zero.matched == 0
    assert zero.new_state is AttemptState.SUBMISSION_UNKNOWN

    runner.succeed(matched=1, job_id="7", job_ids=["7"], state="RUNNING")
    one = ssh_backend.reconcile(token)
    assert one.matched == 1
    assert one.job_id == "7"
    assert one.new_state is AttemptState.RUNNING
    assert runner.request == {"action": "reconcile", "token": str(token)}

    runner.succeed(matched=2, job_ids=["1", "2"], state="NEEDS_RECONCILE")
    many = ssh_backend.reconcile(token)
    assert many.matched == 2
    assert many.job_ids == ["1", "2"]
    assert many.new_state is AttemptState.NEEDS_RECONCILE


def test_reconcile_query_failure_is_error_not_zero_match(ssh_backend, runner):
    """helper 失败/超时是错误，不能当作零匹配。"""
    runner.fail("squeue failed", "unknown")
    with pytest.raises(HelperError):
        ssh_backend.reconcile(uuid.uuid4())
    runner.error = subprocess.TimeoutExpired(cmd="ssh", timeout=1)
    with pytest.raises(SSHTimeoutError):
        ssh_backend.reconcile(uuid.uuid4())
    runner.error = None
    runner.stdout = "not json"
    with pytest.raises(SSHProtocolError):
        ssh_backend.reconcile(uuid.uuid4())


def test_connection_error_raises_on_reconcile(ssh_backend, runner):
    """连接失败在 reconcile 路径显式抛 SSHConnectionError。"""
    runner.returncode = 255
    runner.stderr = "Permission denied (publickey)."
    with pytest.raises(SSHConnectionError):
        ssh_backend.reconcile(uuid.uuid4())


def test_squeue_by_token_parses_job_records(ssh_backend, runner):
    """squeue_by_token 解析 helper jobs 数组。"""
    runner.succeed(
        jobs=[
            {
                "job_id": "5",
                "slurm_state": "PENDING",
                "comment": "rl:abc",
                "submit_time": "2026-01-01T00:00:00Z",
                "reason": "Priority",
            }
        ]
    )
    jobs = ssh_backend.squeue_by_token(uuid.uuid4())
    assert len(jobs) == 1
    assert jobs[0].job_id == "5"
    assert jobs[0].slurm_state == "PENDING"


def test_get_attempt_state_reads_helper_state(ssh_backend, runner):
    """get_attempt_state 解析大小写不敏感的状态。"""
    runner.succeed(state="running", attempt_id=str(uuid.uuid4()))
    assert ssh_backend.get_attempt_state(uuid.uuid4()) is AttemptState.RUNNING
    runner.succeed(state="NOT_SUBMITTED", attempt_id=str(uuid.uuid4()))
    assert ssh_backend.get_attempt_state(uuid.uuid4()) is AttemptState.NOT_SUBMITTED


def test_legacy_sbatch_and_scancel_contract(ssh_backend, runner):
    """兼容层 sbatch/scancel 使用 script_path/cancel action 与错误映射。"""
    token = uuid.uuid4()
    runner.succeed(job_id="42")
    assert ssh_backend.sbatch("/remote/job.sh", token) == "42"
    assert runner.request == {
        "action": "submit",
        "script_path": "/remote/job.sh",
        "token": str(token),
    }

    runner.fail("bad partition", "rejected")
    with pytest.raises(SbatchRejected):
        ssh_backend.sbatch("/remote/job.sh", uuid.uuid4())
    runner.error = subprocess.TimeoutExpired(cmd="ssh", timeout=1)
    with pytest.raises(SbatchOutcomeUnknown):
        ssh_backend.sbatch("/remote/job.sh", uuid.uuid4())

    runner.error = None
    runner.succeed(cancelled=True)
    assert ssh_backend.scancel("42") is True
    assert runner.request == {"action": "cancel", "job_id": "42"}
    with pytest.raises(ValueError, match="job_id"):
        ssh_backend.scancel("")


# ---------------------------------------------------------------------------
# SSH 参数校验与命令构造注入防护
# ---------------------------------------------------------------------------


def test_ssh_config_and_option_injection_guard():
    """配置映射与 option-like host/port 防护；命令构造不含 shell=True。"""
    backend = SSHBackend(
        ssh_config={
            "alias": "hpc429",
            "user": "someone",
            "port": 2200,
            "batch_mode": False,
        }
    )
    assert backend.ssh_target == "hpc429"
    assert backend.port == 2200
    assert backend.batch_mode is False
    cmd = backend._build_ssh_cmd()
    assert "BatchMode=no" in cmd
    assert cmd[-2] == "hpc429"

    with pytest.raises(ValueError):
        SSHBackend(host="-oProxyCommand=evil")
    with pytest.raises(ValueError):
        SSHBackend(host="")
    with pytest.raises(TypeError):
        SSHBackend(ssh_config=123)
    with pytest.raises(ValueError):
        SSHBackend(host="hpc.example.edu", port=70000)
    with pytest.raises(ValueError):
        SSHBackend()


def test_ssh_command_argv_has_no_shell(ssh_backend, runner):
    """ssh argv 是结构化列表；注入式 host 不会进入命令。"""
    runner.succeed(job_id="1", state="QUEUED")
    ssh_backend.submit("#!/bin/bash\n", uuid.uuid4())
    cmd = runner.calls[0]["cmd"]
    assert isinstance(cmd, list)
    assert all(isinstance(part, str) for part in cmd)
    assert "researcher@hpc.example.edu" in cmd


def test_attempt_id_for_token_is_stable():
    """token→attempt_id 回退是确定性的。"""
    token = uuid.uuid4()
    assert attempt_id_for_token(token) == attempt_id_for_token(str(token))


# ---------------------------------------------------------------------------
# helper JSON 协议（handle_request / main）
# ---------------------------------------------------------------------------


class FakeSbatch:
    def __init__(self, job_id="1234", returncode=0, stdout=None, stderr="", error=None):
        self.stdout = stdout if stdout is not None else job_id + "\n"
        self.returncode = returncode
        self.stderr = stderr
        self.error = error
        self.calls: list[list[str]] = []

    def __call__(self, cmd, timeout):
        self.calls.append(list(cmd))
        if self.error is not None:
            raise self.error
        return subprocess.CompletedProcess(cmd, self.returncode, self.stdout, self.stderr)


def test_helper_submit_then_duplicate_does_not_resbatch(ledger_path, monkeypatch):
    """helper 同 token 重复 submit 返回记录，不再次 sbatch。"""
    fake = FakeSbatch("1234")
    monkeypatch.setattr(helper_mod, "_run", fake)
    token = str(uuid.uuid4())
    req = {"action": "submit", "token": token, "script": "#!/bin/bash\necho hi\n"}

    first = helper_mod.handle_request(req, ledger_path)
    assert first["success"] is True
    assert first["job_id"] == "1234"
    assert len(fake.calls) == 1
    assert fake.calls[0][:4] == ["sbatch", "--parsable", "--comment", f"rl:{token}"]

    second = helper_mod.handle_request(req, ledger_path)
    assert second["success"] is True
    assert second["job_id"] == "1234"
    assert second.get("duplicate") is True
    assert len(fake.calls) == 1
    record = json.loads(ledger_path.read_text(encoding="utf-8"))["attempts"][token]
    assert record["state"] == "QUEUED"
    assert record["job_id"] == "1234"
    assert Path(record["script_path"]).read_text(encoding="utf-8").startswith("#!/bin/bash")


def test_helper_rejected_and_unknown_protocols(ledger_path, monkeypatch):
    """helper 拒绝/超时/不可解析输出分别映射 error_kind 协议。"""
    monkeypatch.setattr(
        helper_mod, "_run", FakeSbatch(returncode=1, stderr="Invalid partition")
    )
    token = str(uuid.uuid4())
    req = {"action": "submit", "token": token, "script": "#!/bin/bash\n"}
    first = helper_mod.handle_request(req, ledger_path)
    assert first["success"] is False
    assert first["error_kind"] == "rejected"
    assert first["state"] == "REJECTED"

    second = helper_mod.handle_request(req, ledger_path)
    assert second["success"] is True  # 重复记录仍返回 REJECTED
    assert second["state"] == "REJECTED"
    assert second["job_id"] is None

    monkeypatch.setattr(
        helper_mod,
        "_run",
        FakeSbatch(error=subprocess.TimeoutExpired(cmd="sbatch", timeout=1)),
    )
    timed_out = helper_mod.handle_request(
        {"action": "submit", "token": str(uuid.uuid4()), "script": "#!/bin/bash\n"},
        ledger_path,
    )
    assert timed_out["success"] is False
    assert timed_out["error_kind"] == "unknown"
    assert timed_out["state"] == "SUBMISSION_UNKNOWN"

    monkeypatch.setattr(helper_mod, "_run", FakeSbatch(returncode=0, stdout="lol\n"))
    garbage = helper_mod.handle_request(
        {"action": "submit", "token": str(uuid.uuid4()), "script": "#!/bin/bash\n"},
        ledger_path,
    )
    assert garbage["success"] is False
    assert garbage["state"] == "SUBMISSION_UNKNOWN"


def test_helper_legacy_command_request(ledger_path, monkeypatch):
    """旧式 {"command": "sbatch"} 请求仍走同一 sbatch 协议。"""
    fake = FakeSbatch("555")
    monkeypatch.setattr(helper_mod, "_run", fake)
    result = helper_mod.handle_request(
        {
            "command": "sbatch",
            "params": {
                "script_path": "/remote/job.sh",
                "attempt_token": str(uuid.uuid4()),
            },
        },
        ledger_path,
    )
    assert result["success"] is True
    assert result["job_id"] == "555"
    assert fake.calls[0][-1] == "/remote/job.sh"


def test_helper_reconcile_zero_one_many(ledger_path, monkeypatch):
    """helper reconcile JSON：0/1/多匹配与 job_ids。"""
    token = str(uuid.uuid4())

    def rows(items):
        return "\n".join("|".join(r) for r in items) + "\n"

    monkeypatch.setattr(helper_mod, "_run", FakeSbatch(stdout=rows([])))
    zero = helper_mod.handle_request({"action": "reconcile", "token": token}, ledger_path)
    assert zero["matched"] == 0
    assert zero["state"] == "SUBMISSION_UNKNOWN"

    row = lambda jid, s: [jid, s, f"rl:{token}", "T", "T", "T", "None"]
    monkeypatch.setattr(helper_mod, "_run", FakeSbatch(stdout=rows([row("7", "RUNNING")])))
    one = helper_mod.handle_request({"action": "reconcile", "token": token}, ledger_path)
    assert one["matched"] == 1
    assert one["job_id"] == "7"
    assert one["state"] == "RUNNING"

    monkeypatch.setattr(
        helper_mod,
        "_run",
        FakeSbatch(stdout=rows([row("7", "RUNNING"), row("8", "PENDING")])),
    )
    many = helper_mod.handle_request({"action": "reconcile", "token": token}, ledger_path)
    assert many["matched"] == 2
    assert many["job_ids"] == ["7", "8"]
    assert many["state"] == "NEEDS_RECONCILE"


def test_helper_query_failure_and_exact_token_filter(ledger_path, monkeypatch):
    """squeue 失败是错误（非 0 匹配）；token 过滤精确匹配。"""
    monkeypatch.setattr(
        helper_mod, "_run", FakeSbatch(returncode=1, stderr="squeue: error")
    )
    failed = helper_mod.handle_request(
        {"action": "reconcile", "token": str(uuid.uuid4())}, ledger_path
    )
    assert failed["success"] is False
    assert "squeue" in failed["error"]

    token = str(uuid.uuid4())
    prefix_rows = [
        [str(i), "PENDING", f"rl:{token[:-6]}", "T", "T", "T", "None"]
        for i in range(3)
    ]
    monkeypatch.setattr(
        helper_mod,
        "_run",
        FakeSbatch(stdout="\n".join("|".join(r) for r in prefix_rows) + "\n"),
    )
    result = helper_mod.handle_request({"action": "squeue", "token": token}, ledger_path)
    assert result["matched"] == 0
    assert result["jobs"] == []


def test_helper_state_unknown_attempt(ledger_path):
    """未知 attempt_id 的 state 查询返回 NOT_SUBMITTED。"""
    result = helper_mod.handle_request(
        {"action": "state", "attempt_id": str(uuid.uuid4())}, ledger_path
    )
    assert result["success"] is True
    assert result["state"] == "NOT_SUBMITTED"


def test_helper_main_reads_stdin_writes_single_json(monkeypatch, capsys, ledger_path):
    """CLI 入口从 stdin 读请求、只输出一行 JSON。"""
    monkeypatch.setattr(helper_mod, "_run", FakeSbatch("777"))
    monkeypatch.setenv("RUNLEDGER_HELPER_LEDGER", str(ledger_path))
    payload = json.dumps(
        {"action": "submit", "token": str(uuid.uuid4()), "script": "#!/bin/bash\n"}
    )
    monkeypatch.setattr("sys.stdin", type("S", (), {"read": lambda self: payload})())
    assert helper_mod.main([]) == 0
    out = capsys.readouterr().out.strip()
    result = json.loads(out)
    assert result["success"] is True
    assert result["job_id"] == "777"


def test_helper_rejects_unknown_action_and_relative_path(ledger_path):
    """未知 action / 相对 ledger_path 被拒绝。"""
    unknown = helper_mod.handle_request({"action": "bogus"}, ledger_path)
    assert unknown["success"] is False

    relative = helper_mod.handle_request(
        {
            "action": "state",
            "attempt_id": str(uuid.uuid4()),
            "ledger_path": "rel/x.json",
        },
        ledger_path,
    )
    assert relative["success"] is False

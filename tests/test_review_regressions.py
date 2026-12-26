"""架构审查发现问题的外部行为回归测试（只测用户可感知的外部结果与调度器调用数）。"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

from fake_cluster import FakeClusterEnv, run_pending_jobs
from runledger.backends.ssh_direct import SshDirectBackend, _script_export_base
from runledger.config import ClusterConfig, Config
from runledger.models import AttemptState
from runledger.receipts import parse_sbatch_directives, split_script
from runledger.service import RunService, RunServiceError

_HAS_WSL_BASH = (os.name == "nt" and shutil.which("wsl.exe")) or (os.name != "nt" and shutil.which("bash"))


@pytest.fixture
def ssh_setup(tmp_path, monkeypatch):
    fc = FakeClusterEnv(tmp_path / "fc")
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir()
    (cfg_dir / "credentials.toml").write_text(
        '[clusters.demo]\nhost = "cluster.invalid"\nuser = "alice"\nmode = "ssh"\n'
        "strict_host_key = false\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("RUNLEDGER_CONFIG_DIR", str(cfg_dir))
    monkeypatch.setenv("RUNLEDGER_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("RUNLEDGER_SSH_EXECUTABLE", str(fc.bin_dir / ("ssh.cmd" if os.name == "nt" else "ssh")))
    for k, v in fc.env_overrides().items():
        monkeypatch.setenv(k, v)
    return tmp_path, fc, cfg_dir


def _make_service(tmp_path, cfg_dir):
    return RunService(
        config=Config.load(config_path=cfg_dir / "credentials.toml"),
    )


def _submit_demo(svc, tmp_path, fc, work_posix="/work/review", extra_directives=""):
    wd = tmp_path / "fc" / "remote_fs" / work_posix.lstrip("/")
    wd.mkdir(parents=True, exist_ok=True)
    script = f"#!/bin/bash\n#SBATCH --partition=partCPU\n{extra_directives}echo hello > result.txt\n"
    prev = svc.preview_submit(cluster="demo", job_script=script, workdir=work_posix)
    sub = svc.submit(approval_digest=prev["approval_digest"], cluster="demo")
    assert sub["success"] is True, sub
    return sub, wd


def test_c01_corrupted_remote_claim_fails_closed_never_resubmits(ssh_setup):
    tmp_path, fc, cfg_dir = ssh_setup
    svc = _make_service(tmp_path, cfg_dir)
    sub, wd = _submit_demo(svc, tmp_path, fc)
    aid, token = sub["attempt_id"], sub["attempt_token"]
    assert fc.sbatch_call_count() == 1

    claim_file = wd / ".runledger" / "claims" / f"{token}.json"
    assert claim_file.is_file()
    claim_file.write_text("{truncated-corrupted-json", encoding="utf-8")

    # 绕过本地账本直接模拟同 token 远端请求（例如跨机重放或本地状态丢失后的重试）
    gw = SshDirectBackend(host="cluster.invalid", user="alice", strict_host_key=False)
    real_run = subprocess.run
    with mock.patch("subprocess.run", side_effect=lambda cmd, **kw: _local_ssh_passthrough(real_run, cmd, **kw)):
        res = gw.submit("#!/bin/bash\necho hello > result.txt\n", token, workdir="/work/review", attempt_id=aid)
    assert res.success is False and res.state == AttemptState.SUBMISSION_UNKNOWN
    assert fc.sbatch_call_count() == 1, "远端 claim 文件损坏时必须 fail-closed，绝不能再次调用 sbatch"

    # 通过 RunService 提交也是同样的安全语义（未决保持未决、零新增 sbatch）
    prev2 = svc.preview_submit(cluster="demo", job_script="#!/bin/bash\n#SBATCH --partition=partCPU\necho hello > result.txt\n", workdir="/work/review")
    sub2 = svc.submit(approval_digest=prev2["approval_digest"], cluster="demo")
    assert sub2["attempt_id"] == aid and sub2["job_id"] == sub["job_id"]  # 幂等复用原 attempt，不新发 sbatch
    assert fc.sbatch_call_count() == 1

    # 新 token 提交时若远端 claim 目录存在同名 token 的损坏文件，由上面 gw.submit 分支已验证 fail-closed（sbatch 未增）


def test_c02_scancel_followup_squeue_failure_is_not_reported_as_cancelled(ssh_setup):
    tmp_path, fc, cfg_dir = ssh_setup
    fc.save_jobs({
        "777": {"job_id": "777", "state": "RUNNING", "comment": "", "partition": "partCPU", "name": "j", "reason": "None"},
    })
    # 取消前核验成功；scancel 之后的取消后复查失败
    fc.set_scenario(squeue_fail_after_scancel=True)
    svc = _make_service(tmp_path, cfg_dir)
    out = svc.cancel("777", cluster="demo")
    assert out["confirmed"] is False, out
    assert out["success"] is False
    assert out["state"] != "cancelled"
    assert out.get("error") == "cancel_unknown"
    assert out.get("kind") == "reconcile", f"取消结果未确认属于需对账类: {out}"


def test_c04_squeue_query_failure_is_not_exit_zero_and_not_not_submitted(ssh_setup):
    tmp_path, fc, cfg_dir = ssh_setup
    fc.set_scenario(squeue_mode="fail")
    svc = _make_service(tmp_path, cfg_dir)
    with pytest.raises(RunServiceError) as ei:
        svc.status("12345", cluster="demo")
    assert ei.value.kind == "transport" and ei.value.exit_code() == 2

    with pytest.raises(RunServiceError):
        svc.list_jobs(cluster="demo")


def test_c05_export_none_script_still_writes_receipt_for_its_attempt(ssh_setup):
    tmp_path, fc, cfg_dir = ssh_setup
    assert _script_export_base("#!/bin/bash\n#SBATCH --export=NONE\nx=1\ncat <<EOF\n#SBATCH --export=ALL\nEOF\n") == "NONE"

    sub, wd = _submit_demo(
        tmp_path and _make_service(tmp_path, cfg_dir), tmp_path, fc,
        work_posix="/work/export-none", extra_directives="#SBATCH --export=NONE\n",
    )
    if not _HAS_WSL_BASH:
        pytest.skip("需要 bash 执行真实回执")
    aid, jid = sub["attempt_id"], sub["job_id"]
    jobs = fc.jobs()
    # 检查 remote_agent 传给 sbatch 的 --export 确实包含 RL_ATTEMPT_ID 且不触发 NONE/NIL 怪癖
    exp_arg = jobs[jid]["export"]
    assert f"RL_ATTEMPT_ID={aid}" in exp_arg
    assert exp_arg != "NONE" and "NIL" not in exp_arg

    run_pending_jobs(fc.root, {jid: "/work/export-none"}, only_job_id=jid)
    expected_receipt = wd / ".runledger" / aid / "receipt.exited.json"
    assert expected_receipt.is_file(), f"回执必须写在对应 attempt 目录下，实际目录内容: {list((wd / '.runledger').glob('*/receipt.exited.json'))}"
    payload = json.loads(expected_receipt.read_text(encoding="utf-8"))
    assert payload["attempt_id"] == aid and payload["exit_code"] == 0
    assert not (wd / ".runledger" / "unknown" / "receipt.exited.json").exists()


def test_c03_unknown_sacct_state_never_defaults_to_completed_or_success(ssh_setup):
    from runledger import remote_agent

    # 直接在自包含函数命名空间上验证未知 sacct 状态映射（无外部命令、纯本地模拟 _run_cmd）
    ns = {}
    src = remote_agent._self_contained_source()
    exec(compile(src, "<rl_agent>", "exec"), ns)

    def fake_run_cmd(cmd, timeout=15):
        if "sacct" in cmd[0]:
            if len(cmd) > 3 and any("JobID,State" in part for part in cmd):
                return subprocess.CompletedProcess(cmd, 0, "999|STAGE_OUT|0:0|N/A|N/A|00:01:00\n", "")
            return subprocess.CompletedProcess(cmd, 0, "999\n", "")
        raise AssertionError(cmd)

    ns["_run_cmd"] = fake_run_cmd
    # remote_agent 模块函数的全局 dict 不是 ns，需要替换 __globals__
    g = ns["_sacct_job"].__globals__
    orig_run, orig_avail = g["_run_cmd"], g["_sacct_available"]
    try:
        g["_run_cmd"] = fake_run_cmd
        g["_sacct_available"] = lambda: True
        res = ns["_sacct_job"]("999")
        assert res["state"] == "RUNNING"  # STAGE_OUT 是活跃态 → RUNNING，不是 COMPLETED

        def unknown_state(cmd, timeout=15):
            if any("JobID,State" in part for part in cmd):
                return subprocess.CompletedProcess(cmd, 0, "999|MYSTERY_STATE|0:0|N/A|N/A|00:01:00\n", "")
            return subprocess.CompletedProcess(cmd, 0, "999\n", "")
        g["_run_cmd"] = unknown_state
        res2 = ns["_sacct_job"]("999")
        assert res2["state"] == "NEEDS_RECONCILE", "未知 sacct 状态必须 NEEDS_RECONCILE，绝不能默认 COMPLETED_UNVALIDATED"
    finally:
        g["_run_cmd"], g["_sacct_available"] = orig_run, orig_avail


def test_c06_local_backend_passes_attempt_id_export_without_changing_default_argv():
    from runledger.backends.local import LocalBackend

    captured = {}

    def fake_run(cmd, timeout=None):
        captured["cmd"] = cmd
        return subprocess.CompletedProcess(cmd, 0, "12345\n", "")

    b = LocalBackend()
    with mock.patch.object(b, "_require", return_value="/usr/bin/sbatch"), mock.patch.object(b, "_run", side_effect=fake_run):
        jid = b.sbatch("/tmp/job.sh", "tok-abc", export_vars={"RL_ATTEMPT_ID": "att-123"})
    assert jid == "12345"
    assert captured["cmd"] == [
        "sbatch", "--parsable", "--comment", "rl:tok-abc",
        "--export", "RL_ATTEMPT_ID=att-123", "/tmp/job.sh",
    ]


def test_c07_digest_replay_after_reconcile_returns_recovered_attempt_without_new_sbatch(ssh_setup):
    tmp_path, fc, cfg_dir = ssh_setup
    fc.set_scenario(drop_response_for_action="submit")
    svc = _make_service(tmp_path, cfg_dir)
    wd_posix = "/work/digest-replay-after-reconcile"
    (tmp_path / "fc" / "remote_fs" / "work" / "digest-replay-after-reconcile").mkdir(parents=True)
    script = "#!/bin/bash\n#SBATCH --partition=partCPU\necho hi > a.txt\n"
    prev = svc.preview_submit(cluster="demo", job_script=script, workdir=wd_posix)
    digest = prev["approval_digest"]

    r1 = svc.submit(approval_digest=digest, cluster="demo")
    assert r1["state"] == "submission_unknown" and fc.sbatch_call_count() == 1

    # 未决时重放同一个 digest：不重复 sbatch，报告未决
    r_replay_pending = svc.submit(approval_digest=digest, cluster="demo")
    assert fc.sbatch_call_count() == 1 and r_replay_pending["attempt_id"] == r1["attempt_id"]

    # reconcile 找回原 job_id 后，再重放原 digest → 返回恢复后的真实状态（queued）与原 job_id，sbatch 仍为 1 次
    rec = svc.reconcile(r1["attempt_id"], cluster="demo")
    assert r1["job_id"] is None  # 响应丢失时本地原本不知 job_id
    assert rec["state"] == "queued" and rec["job_id"] is not None
    r_replay_after = svc.submit(approval_digest=digest, cluster="demo")
    assert r_replay_after["success"] is True and r_replay_after["job_id"] == rec["job_id"]
    assert "replayed_approval_digest" in r_replay_after["warnings"]
    assert fc.sbatch_call_count() == 1


def test_c08_chdir_with_spaces_is_quoted_and_wrapper_injection_does_not_duplicate():
    from runledger.receipts import wrap_script

    script = "#!/bin/bash\necho hi > a.txt\n"
    wrapped = wrap_script(script, "/work/a b")
    directives, _ = split_script(wrapped)
    opts = parse_sbatch_directives(directives)
    assert opts["chdir"] == "/work/a b"
    assert "'/work/a b'" in directives[-1]
    # 用户 body 里出现 '#SBATCH --export' 文本不应污染 base export 判断
    assert _script_export_base("#!/bin/bash\necho '#SBATCH --export=NONE'\n") == "ALL"


def _local_ssh_passthrough(real_run, cmd, **kwargs):
    if cmd and cmd[0] == "ssh":
        exe = os.environ.get("RUNLEDGER_SSH_EXECUTABLE")
        if exe:
            cmd = [exe, *cmd[1:]]
    kwargs["env"] = dict(os.environ)
    return real_run(cmd, **kwargs)


def _run_cli_proc(args, cfg_dir, state_dir, fc):
    env = dict(os.environ, **fc.env_overrides())
    env.update(
        RUNLEDGER_CONFIG_DIR=str(cfg_dir),
        RUNLEDGER_STATE_DIR=str(state_dir),
        RUNLEDGER_SSH_EXECUTABLE=str(fc.bin_dir / ("ssh.cmd" if os.name == "nt" else "ssh")),
        PYTHONPATH=str(Path(__file__).resolve().parents[1]),
        PYTHONUTF8="1",
        PYTHONIOENCODING="utf-8",
    )
    return subprocess.run(
        [sys.executable, "-B", "-m", "runledger.cli", *args],
        env=env, cwd=str(cfg_dir.parent), capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
    )


def test_cli_exit_codes_for_query_failure_cancel_unknown_and_validate_failed(ssh_setup):
    tmp_path, fc, cfg_dir = ssh_setup
    state_dir = tmp_path / "state"
    svc = _make_service(tmp_path, cfg_dir)
    sub, wd = _submit_demo(svc, tmp_path, fc, work_posix="/work/exit-codes")
    aid, jid = sub["attempt_id"], sub["job_id"]

    # 正常对账/查询确认排队 → 0
    ok_rec = _run_cli_proc(["reconcile", aid, "--json", "--cluster", "demo"], cfg_dir, state_dir, fc)
    assert ok_rec.returncode == 0 and json.loads(ok_rec.stdout)["state"] == "queued"

    # squeue 查询故障：status 裸 job_id 返回传输错误退出码 2，绝不是 0 也不是 1 未找到
    fc.set_scenario(squeue_mode="fail")
    failed_status = _run_cli_proc(["status", "12345", "--json", "--cluster", "demo"], cfg_dir, state_dir, fc)
    assert failed_status.returncode == 2, (failed_status.returncode, failed_status.stdout)
    err_payload = json.loads(failed_status.stdout)
    assert err_payload["success"] is False and err_payload["error"] == "query_failed"
    fc.set_scenario(squeue_mode="normal", squeue_fail_calls=[])

    # scancel 成功但复查 squeue 失败 → 未确认取消，返回未决/需对账退出码 3，且账本不会被写成 cancelled
    fc.set_scenario(squeue_fail_after_scancel=True)
    cancel_proc = _run_cli_proc(["cancel", jid, "--json", "--cluster", "demo"], cfg_dir, state_dir, fc)
    assert cancel_proc.returncode == 3, (cancel_proc.returncode, cancel_proc.stdout)
    assert json.loads(cancel_proc.stdout)["confirmed"] is False
    fc.set_scenario(squeue_fail_calls=[], squeue_fail_after_scancel=False)
    st_after_cancel = json.loads(_run_cli_proc(["status", aid, "--json", "--cluster", "demo"], cfg_dir, state_dir, fc).stdout)
    assert st_after_cancel["state"] != "cancelled"

    # 执行失败（非零退出回执）：reconcile 返回 1，validate 也返回 1（EXECUTION_FAILED）
    if _HAS_WSL_BASH:
        script = "#!/bin/bash\n#SBATCH --partition=partCPU\necho partial > bad.out\nexit 7\n"
        # 新 workdir 避免与前面 intent 冲突
        wd2 = tmp_path / "fc" / "remote_fs" / "work" / "exit-failed-job"
        wd2.mkdir(parents=True, exist_ok=True)
        # 直接在服务层用 plan 提交以包含 expected_artifacts
        from runledger.planning import SubmissionPlan
        from runledger.models import Intent, Artifact, ResourceSpec
        intent = Intent(command="run failed", workdir="/work/exit-failed-job", expected_artifacts=[Artifact(name="res", path_pattern="bad.out")])
        sub2 = svc.submit(intent=intent, resources=ResourceSpec(cpu=1), script=script, cluster="demo")
        assert sub2["success"] is True, sub2
        jid2 = sub2["job_id"]
        run_pending_jobs(fc.root, {jid2: "/work/exit-failed-job"}, only_job_id=jid2)
        jobs = fc.jobs()
        jobs[jid2]["gone"] = True
        fc.save_jobs(jobs)
        rec2 = _run_cli_proc(["reconcile", sub2["attempt_id"], "--json", "--cluster", "demo"], cfg_dir, state_dir, fc)
        assert rec2.returncode == 1, (rec2.returncode, rec2.stdout)
        assert json.loads(rec2.stdout)["state"] == "failed"
        val2 = _run_cli_proc(["validate", sub2["attempt_id"], "--json", "--cluster", "demo"], cfg_dir, state_dir, fc)
        assert val2.returncode == 1, (val2.returncode, val2.stdout)
        assert json.loads(val2.stdout)["artifact_state"] == "EXECUTION_FAILED"

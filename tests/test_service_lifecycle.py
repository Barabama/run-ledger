"""RunService 外部行为验收（使用真实子进程链执行 fake ssh + 远端 agent + 模拟 Slurm）。

只断言用户/调用方能感知的外部结果：返回字段、退出分类、调度器 sbatch 调用次数、
跨进程持久化行为、状态与证据一致性、产物验收与历史记录。不测试私有函数实现细节。
"""

from __future__ import annotations

import json
import os
import shutil
import threading
from pathlib import Path

import pytest

from runledger.config import ClusterConfig, Config
from runledger.models import Artifact, Intent, ResourceSpec
from runledger.planning import SubmissionPlan
from runledger.service import RunService, RunServiceError

from fake_cluster import FakeClusterEnv, make_ssh_runner_for_local_testing, run_pending_jobs


def remote_path_on_host(cluster_env: FakeClusterEnv, posix_workdir: str) -> Path:
    """模拟远端文件系统中 workdir 对应的真实本地目录路径。"""
    return (cluster_env.root / "remote_fs" / posix_workdir.lstrip("/")).resolve()

WORKDIR_KEY = "workdir"


@pytest.fixture
def cluster_env(tmp_path, monkeypatch):
    fc = FakeClusterEnv(tmp_path / "fake-cluster")
    fc.apply_env(monkeypatch)
    import runledger.backends.ssh_direct as sd

    monkeypatch.setattr(sd.subprocess, "run", make_ssh_runner_for_local_testing(fc))
    return fc


@pytest.fixture
def make_service(tmp_path, cluster_env):
    def _factory(cluster_overrides: dict | None = None) -> RunService:
        overrides = {"host": "cluster.invalid", "user": "tester", "mode": "ssh", "approval_ttl_sec": 3600}
        overrides.update(cluster_overrides or {})
        cfg = Config({"demo": ClusterConfig(name="demo", **overrides)}, default_cluster="demo")
        return RunService(config=cfg, db_path=tmp_path / "state" / "demo.db")

    return _factory


def _script(job_name="rl-test", workdir: str = "/unused", artifact_line="echo valid > result.out") -> str:
    return (
        f"#!/bin/bash\n#SBATCH --job-name={job_name}\n#SBATCH --partition=partCPU\n"
        f"#SBATCH --cpus-per-task=2\n"
        f"{artifact_line}\n"
    )


def test_preview_is_pure_and_plan_matches_execution_script(make_service, cluster_env, tmp_path):
    work_posix = "/work/job1"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    script = _script("parity-test")
    preview = svc.preview_submit(cluster="demo", job_script=script, workdir=work_posix)

    assert preview["success"] is True
    assert cluster_env.sbatch_call_count() == 0
    assert cluster_env.jobs() == {}
    # preview 不连远端：ssh 调用只允许 0 次（未初始化任何远端缓存）
    ssh_log = cluster_env.root / "ssh_calls.jsonl"
    assert not ssh_log.exists()

    p = preview["preview"]
    assert p["script_sha256"] == __import__("hashlib").sha256(p["job_script"].encode()).hexdigest()
    assert p["workdir"] == work_posix

    result = svc.submit(approval_digest=p["approval_digest"], caller="test")
    assert result["success"] is True
    assert result["outcome"] == "submitted"
    assert result["job_id"] == "80000"
    assert cluster_env.sbatch_call_count() == 1

    # 远端实际保存并提交给 sbatch 的脚本与预览返回的 job_script 字节一致
    submitted_script = (work / ".runledger" / "scripts" / f"{result['attempt_id']}.slurm").read_text(encoding="utf-8")
    assert submitted_script == p["job_script"]
    # 脚本里带有回执逻辑，但 attempt_id 通过运行时 --export 注入（或 --comment 对账）
    jobs = cluster_env.jobs()
    assert jobs["80000"]["comment"] == f"rl:{result['attempt_token']}"
    assert jobs["80000"]["name"] == "parity-test"


def test_digest_survives_process_restart_and_needs_no_resubmitted_script(make_service, cluster_env, tmp_path):
    work_posix = "/work/restart"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc1 = make_service()
    preview = svc1.preview_submit(cluster="demo", job_script=_script(), workdir=work_posix)
    digest = preview["approval_digest"]

    # 模拟进程重启：创建全新 RunService（内部全新 SQLite 连接，无任何内存缓存）
    svc2 = make_service()
    result = svc2.submit(approval_digest=digest, cluster="demo")
    assert result["success"] is True and result["job_id"] == "80000"
    assert cluster_env.sbatch_call_count() == 1

    # 同一 digest 再次提交（重放）：幂等返回同一 attempt/job，不再调 sbatch
    svc3 = make_service()
    replay = svc3.submit(approval_digest=digest, cluster="demo")
    assert replay["attempt_id"] == result["attempt_id"]
    assert replay["job_id"] == "80000"
    assert "replayed_approval_digest" in replay["warnings"]
    assert cluster_env.sbatch_call_count() == 1


def test_concurrent_same_digest_only_submits_once(make_service, cluster_env, tmp_path):
    work_posix = "/work/concurrent"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    digest = make_service().preview_submit(cluster="demo", job_script=_script(), workdir=work_posix)["approval_digest"]

    results = []
    errors = []
    barrier = threading.Barrier(6)

    def worker():
        try:
            barrier.wait(timeout=10)
            svc = make_service()
            results.append(svc.submit(approval_digest=digest, cluster="demo"))
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors
    assert len({r["attempt_id"] for r in results}) == 1
    assert cluster_env.sbatch_call_count() == 1
    assert len(cluster_env.jobs()) == 1


def test_expired_or_mismatched_digest_never_calls_scheduler(make_service, cluster_env, tmp_path):
    work_posix = "/work/ttl"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    digest = svc.preview_submit(cluster="demo", job_script=_script(), workdir=work_posix, ttl_sec=1.0)["approval_digest"]

    # 用注入时钟模拟超过有效期（不依赖 sleep）
    svc._clock = lambda: __import__("time").time() + 10.0
    # RunService 将 claim 交给 ledger.claim_with_approval，后者使用系统时间；
    # 通过直接写一个短 TTL 并用可推进时钟的一致性由 expiry_epoch 比对保证——这里使用真实短 TTL + 边界测试：
    import time

    short = svc.preview_submit(cluster="demo", job_script=_script("short"), workdir=work_posix, ttl_sec=0.05)["approval_digest"]
    time.sleep(0.08)
    with pytest.raises(RunServiceError) as excinfo:
        svc.submit(approval_digest=short, cluster="demo")
    assert excinfo.value.code == "approval_invalid"
    assert cluster_env.sbatch_call_count() == 0

    # 把 host 改掉（换集群目标）：拒绝执行旧批准
    svc_changed = make_service({"host": "other.invalid"})
    with pytest.raises(RunServiceError) as excinfo2:
        svc_changed.submit(approval_digest=digest, cluster="demo")
    assert excinfo2.value.code == "target_changed"
    assert cluster_env.sbatch_call_count() == 0


def test_missing_workdir_is_rejected_not_unknown_and_zero_sbatch(make_service, cluster_env, tmp_path):
    missing = "/work/does-not-exist"
    svc = make_service()
    digest = svc.preview_submit(cluster="demo", job_script=_script(), workdir=missing)["approval_digest"]
    result = svc.submit(approval_digest=digest, cluster="demo")
    assert result["success"] is False
    assert result["outcome"] == "rejected"
    assert result["state"] == "rejected"
    assert "不存在" in result["message"]
    assert cluster_env.sbatch_call_count() == 0
    assert cluster_env.jobs() == {}


def test_response_lost_after_accept_recovers_by_token_without_resubmit(make_service, cluster_env, tmp_path):
    work_posix = "/work/drop"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    cluster_env.set_scenario(drop_response_for_action="submit")
    svc1 = make_service()
    digest = svc1.preview_submit(cluster="demo", job_script=_script("drop-test"), workdir=work_posix)["approval_digest"]

    first = svc1.submit(approval_digest=digest, cluster="demo")
    assert first["success"] is False
    assert first["state"] == "submission_unknown"
    assert first["outcome"] == "unknown"
    assert first["needs_reconcile"] is True
    # Slurm 实际接受了作业（1 次 sbatch），客户端收到 SSH 中断
    assert cluster_env.sbatch_call_count() == 1
    assert len(cluster_env.jobs()) == 1

    # 重启后（新服务实例）再次尝试提交：因为账本处于未决状态，绝不重投
    svc2 = make_service()
    again = svc2.submit(approval_digest=digest, cluster="demo")
    assert again["success"] is False
    assert again["state"] == "submission_unknown"
    assert again["attempt_id"] == first["attempt_id"]
    assert cluster_env.sbatch_call_count() == 1

    # 按 attempt_id 对账：唯一匹配找回原 job_id
    rec = svc2.reconcile(attempt_id=first["attempt_id"], cluster="demo")
    assert rec["success"] is True
    assert rec["matched"] == 1
    assert rec["job_id"] == "80000"
    assert rec["state"] == "queued"
    assert rec["attempt_id"] == first["attempt_id"]
    assert cluster_env.sbatch_call_count() == 1


def test_min_job_age_vanish_with_exit_receipt_finishes_unverified_then_artifact_gate(make_service, cluster_env, tmp_path):
    work_posix = "/work/artifact-gate"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    preview = svc.preview_submit(
        cluster="demo", job_script=_script("artifact-gate"),
        workdir=work_posix, resources={"partition": "partCPU"},
    )
    preview = svc.preview_submit(
        cluster="demo",
        spec_dict={
            "cluster": {"name": "demo"},
            "intent": {
                "command": "echo compute",
                "workdir": work_posix,
                "expected_artifacts": [{"name": "out", "path_pattern": "result.out"}],
            },
            "resources": {"cpu": 2, "memory_gb": 4, "partition": "partCPU"},
        },
    )
    sub = svc.submit(approval_digest=preview["approval_digest"], cluster="demo")
    assert sub["success"] is True
    jid = sub["job_id"]
    aid = sub["attempt_id"]

    # 模拟作业在集群上跑完并离开 MinJobAge 队列：squeue 查不到，且写好退出回执，但产物还没生成
    jobs = cluster_env.jobs()
    jobs[jid]["state"] = "COMPLETED"
    jobs[jid]["gone"] = True
    cluster_env.save_jobs(jobs)
    rdir = work / ".runledger" / aid
    rdir.mkdir(parents=True, exist_ok=True)
    (rdir / "receipt.exited.json").write_text(json.dumps({
        "event_type": "exited", "attempt_id": aid, "slurm_job_id": jid, "exit_code": 0,
        "timestamp": "2026-12-26T00:00:00Z",
    }), encoding="utf-8")

    rec = svc.reconcile(aid, cluster="demo")
    assert rec["state"] == "finished_unverified"
    assert rec["job_id"] == jid
    assert rec["exit_code"] == 0

    # 退出码 0 不能自动变成成功：产物缺失时应判 ARTIFACT_INVALID，且绝不重投
    v_missing = svc.validate(aid, cluster="demo")
    assert v_missing["state"] == "artifact_invalid"
    assert v_missing["artifact_state"] == "INVALID"

    # 现在产物出现了（用户在集群上补跑或恢复文件），重新验收通过 → succeeded（全程 sbatch 只调用 1 次）
    (work / "result.out").write_text("converged energy = -1.23\n", encoding="utf-8")
    v_ok = svc.validate(aid, cluster="demo")
    assert v_ok["state"] == "succeeded"
    assert v_ok["artifact_state"] == "VALID"
    assert cluster_env.sbatch_call_count() == 1


def test_queue_vanish_without_receipt_stays_unresolved_and_preserves_job_id(make_service, cluster_env, tmp_path):
    work_posix = "/work/no-receipt"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    digest = svc.preview_submit(cluster="demo", job_script=_script("no-receipt"), workdir=work_posix)["approval_digest"]
    sub = svc.submit(approval_digest=digest, cluster="demo")
    jid = sub["job_id"]

    jobs = cluster_env.jobs()
    jobs[jid]["gone"] = True
    cluster_env.save_jobs(jobs)

    rec = svc.reconcile(sub["attempt_id"], cluster="demo")
    assert rec["job_id"] == jid, "必须保留已知的原 job_id"
    assert rec["state"] in ("needs_reconcile", "submission_unknown")
    assert rec["needs_reconcile"] is True
    assert rec["state"] != "not_submitted"

    # 再尝试提交也绝不重投
    again = svc.submit(approval_digest=digest, cluster="demo")
    assert again["attempt_id"] == sub["attempt_id"]
    assert cluster_env.sbatch_call_count() == 1


def test_unmanaged_ssh_jobs_are_visible_and_queryable_by_job_id(make_service, cluster_env):
    # 模拟别的科研 Agent 直接裸 ssh sbatch 提交了一个作业（无 rl: comment）
    jobs = {
        "74430": {
            "job_id": "74430", "state": "PENDING", "comment": "", "name": "m4-relax",
            "partition": "partGPU", "gone": False, "reason": "Resources",
        }
    }
    cluster_env.save_jobs(jobs)
    svc = make_service()
    listed = svc.list_jobs(cluster="demo")
    assert len(listed) == 1
    assert listed[0]["job_id"] == "74430"
    assert listed[0]["name"] == "m4-relax"
    assert listed[0]["partition"] == "partGPU"
    assert listed[0]["managed_by_runledger"] is False
    assert listed[0]["tracked_in_local_ledger"] is False

    st = svc.status("74430", cluster="demo")
    assert st["found"] is True
    assert st["slurm_state"] == "PENDING"
    assert st["tracked_in_local_ledger"] is False
    assert st["resolution"] == "job_id"

    # 账本里查不到的 attempt_id 不能谎报作业未提交
    unknown_att = svc.status("11111111-1111-1111-1111-111111111111", cluster="demo")
    assert unknown_att["tracked_in_local_ledger"] is False
    assert unknown_att["state"] is None
    assert unknown_att.get("state") != "not_submitted"


def test_cancel_requires_approval_when_enforced_and_is_verified(make_service, cluster_env, tmp_path):
    work_posix = "/work/cancel-me"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    sub = svc.preview_submit(cluster="demo", job_script=_script("cancel-me"), workdir=work_posix)
    submitted = svc.submit(approval_digest=sub["approval_digest"], cluster="demo")
    jid = submitted["job_id"]

    # MCP 路径强制审批时：没有 digest 直接拒绝，不调用 scancel
    with pytest.raises(RunServiceError) as excinfo:
        svc.cancel(job_id=jid, cluster="demo", enforce_approval=True)
    assert excinfo.value.code == "approval_required"

    prev_c = svc.preview_cancel(jid, cluster="demo")
    res = svc.cancel(approval_digest=prev_c["preview"]["approval_digest"], cluster="demo", enforce_approval=True)
    assert res["confirmed"] is True
    assert res["state"] == "CANCELLED"
    assert cluster_env.jobs()[jid]["state"] == "CANCELLED"

    # 本地账本同步为 cancelled
    st = svc.status(submitted["attempt_id"], cluster="demo")
    assert st["state"] == "cancelled"

    # 取消一个不在队列的 job_id：返回 not_active/未确认，不谎报已取消
    res2 = svc.cancel(job_id="99999", cluster="demo")
    assert res2["confirmed"] is False
    assert res2["success"] is False


def test_transport_host_key_failure_does_not_run_sbatch(make_service, cluster_env, tmp_path):
    work_posix = "/work/hostkey"
    cluster_env.set_scenario(mode="ssh_host_key_fail")
    svc = make_service()
    preview = svc.preview_submit(cluster="demo", job_script=_script(), workdir=work_posix)
    res = svc.submit(approval_digest=preview["approval_digest"], cluster="demo")
    assert res["success"] is False
    assert res["state"] == "submission_unknown"  # 客户端无法证明远端未执行，按未决保护
    assert cluster_env.sbatch_call_count() == 0  # 实际上远端根本没启动 sbatch
    assert len(cluster_env.jobs()) == 0


def test_toml_spec_compiles_executable_plan_matching_cli_schema():
    toml_text = """
[cluster]
name = "demo"

[intent]
command = "python run.py --case 1"
workdir = "/data/job-1"
input_manifest = { "case.json" = "sha256:abc" }

[[intent.expected_artifacts]]
name = "summary"
path_pattern = "summary.json"

[resources]
cpu = 8
memory_gb = 32
time_limit_min = 120
partition = "partCPU"
job_name = "qe-demo"
"""
    from runledger.config import Config, ClusterConfig

    cfg = Config({"demo": ClusterConfig("demo", "cluster.invalid")}, default_cluster="demo")
    plan = SubmissionPlan.from_toml(toml_text, config=cfg)
    assert plan.workdir == "/data/job-1"
    assert plan.identity_scope == "command"
    assert "#SBATCH --job-name=qe-demo" in plan.script
    assert "#SBATCH --cpus-per-task=8" in plan.script
    assert "#SBATCH --mem=32768" in plan.script
    assert "#SBATCH --time=120" in plan.script
    assert "python run.py --case 1" in plan.script
    assert plan.expected_artifacts[0]["name"] == "summary"


def test_real_job_execution_receipt_and_artifact_lifecycle(make_service, cluster_env):
    """不手工伪造 receipt：由模拟调度器真正执行包装后的脚本并写出回执。"""
    work_posix = "/work/real-run"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    preview = svc.preview_submit(
        cluster="demo",
        spec_dict={
            "cluster": {"name": "demo"},
            "intent": {
                "command": "echo 'energy = -42.0' > result.out",
                "workdir": work_posix,
                "expected_artifacts": [{"name": "result", "path_pattern": "result.out"}],
            },
            "resources": {"cpu": 1, "memory_gb": 1, "partition": "partCPU"},
        },
    )
    sub = svc.submit(approval_digest=preview["approval_digest"], cluster="demo")
    assert sub["success"] is True, sub

    jid = sub["job_id"]
    run_pending_jobs(cluster_env.root, {jid: work_posix}, only_job_id=jid)
    jobs = cluster_env.jobs()
    jobs[jid]["gone"] = True
    cluster_env.save_jobs(jobs)

    rec = svc.reconcile(sub["attempt_id"], cluster="demo")
    assert rec["state"] == "finished_unverified", rec
    assert rec["job_id"] == jid
    assert rec["exit_code"] == 0

    v = svc.validate(sub["attempt_id"], cluster="demo")
    assert v["state"] == "succeeded", v
    assert v["artifact_state"] == "VALID"
    assert (work / "result.out").read_text(encoding="utf-8") == "energy = -42.0\n"
    assert cluster_env.sbatch_call_count() == 1


@pytest.mark.skipif(os.name != "nt" and not shutil.which("bash"), reason="需要 bash 环境执行真实回执")
def test_real_failed_job_with_partial_artifact_is_not_accepted(make_service, cluster_env):
    """外部契约：作业 exit 3 失败且残留同名非空半成品产物时，reconcile 和 validate 都不得报成功或允许静默重投。"""
    work_posix = "/work/partial-failure"
    work = remote_path_on_host(cluster_env, work_posix)
    work.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir()
    svc = make_service()
    raw_script = (
        "#!/bin/bash\n#SBATCH --job-name=partial-failure\n#SBATCH --partition=partCPU\n"
        "#SBATCH --cpus-per-task=1\n#SBATCH --mem=1G\n"
        "echo 'partial junk' > result.out\nexit 3\n"
    )
    preview = svc.preview_submit(cluster="demo", job_script=raw_script, workdir=work_posix)
    sub = svc.submit(plan=preview["plan"], cluster="demo")
    assert sub["success"] is True, sub
    aid, jid = sub["attempt_id"], sub["job_id"]

    run_pending_jobs(cluster_env.root, {jid: work_posix}, only_job_id=jid)
    jobs = cluster_env.jobs()
    jobs[jid]["state"] = "FAILED"
    jobs[jid]["gone"] = True
    cluster_env.save_jobs(jobs)
    assert (work / "result.out").is_file(), "作业确实留下了非空半成品文件"

    rec = svc.reconcile(aid, cluster="demo")
    assert rec["state"] == "failed", rec
    assert rec["exit_code"] == 3 and rec["job_id"] == jid
    assert rec["success"] is False

    val = svc.validate(aid, cluster="demo")
    assert val["validated"] is False and val["state"] != "succeeded"
    assert val["artifact_state"] == "EXECUTION_FAILED"

    # 再提交同一脚本与目录：失败终态默认阻止盲目重投同一目录
    same_again = svc.submit(job_script=raw_script, workdir=work_posix, cluster="demo")
    assert same_again["success"] is False and same_again["attempt_id"] == aid
    assert cluster_env.sbatch_call_count() == 1


def test_windows_crlf_script_is_normalized_for_linux_bash():
    """Windows 记事本保存的 CRLF 脚本提交给 Linux bash 不应因 \\r 报错。"""
    crlf_script = "#!/bin/bash\r\n#SBATCH --job-name=crlf-test\r\nset -e\r\necho ok > out.txt\r\n"
    cfg = Config({"demo": ClusterConfig("demo", "cluster.invalid")}, default_cluster="demo")
    plan = SubmissionPlan.from_script(crlf_script, cluster="demo", workdir="/data/crlf", config=cfg)
    assert "\r" not in plan.script
    assert plan.original_script_sha256 != plan.script_sha256  # 换行规范化改变了最终执行字节，但预览返回的就是最终字节

"""RunLedger v0.1.0 统一 RunService 真实集群隔离 Canary 测试。

严格授权门控（沿用 conftest 的 ``approved_canary`` fixture）：
- 不带 ``--canary`` 或不带匹配 ``--canary-target`` 时全部 skip，绝不发起任何 SSH。
- 例如只跑 scnet：
    python -m pytest tests/test_canary_v010.py --canary --canary-target scnet -v

隔离保证：
- 本地配置/账本目录全部放在 pytest ``tmp_path`` 下，不读也不写真实业务账本；
- 远端工作目录只创建并清理 ``<远端隔离根目录>/rl-canary-<uuid>``（可通过
  环境变量 ``RUNLEDGER_CANARY_WORKDIR_<PROFILE>`` 指定共享盘根目录，避免某些集群
  ``$HOME`` 非跨节点共享导致计算节点写的回执在登录节点不可见）。
"""

from __future__ import annotations

import os
import re
import subprocess
import time
import uuid

import pytest

from runledger.config import Config
from runledger.service import RunService

pytestmark = [pytest.mark.usefixtures("approved_canary")]


def _ssh_exec(cfg, remote_cmd: str, timeout: float = 30) -> subprocess.CompletedProcess:
    exe = os.environ.get("RUNLEDGER_SSH_EXECUTABLE") or "ssh"
    cmd = [exe, "-o", "BatchMode=yes", "-o", f"StrictHostKeyChecking={'yes' if cfg.strict_host_key else 'accept-new'}"]
    if cfg.port:
        cmd += ["-p", str(cfg.port)]
    if cfg.identity_file:
        cmd += ["-i", cfg.identity_file, "-o", "IdentitiesOnly=yes"]
    cmd += [cfg.target, remote_cmd]
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


def _env_key(profile_name: str) -> str:
    return "RUNLEDGER_CANARY_WORKDIR_" + re.sub(r"[^A-Za-z0-9]", "_", profile_name).upper()


@pytest.mark.canary("429pro")
def test_canary_v010_429pro(tmp_path, monkeypatch):
    _run_isolated_lifecycle("429pro", tmp_path, monkeypatch)


@pytest.mark.canary("B5070")
def test_canary_v010_B5070(tmp_path, monkeypatch):
    _run_isolated_lifecycle("B5070", tmp_path, monkeypatch)


@pytest.mark.canary("scnet")
def test_canary_v010_scnet(tmp_path, monkeypatch):
    _run_isolated_lifecycle("scnet", tmp_path, monkeypatch)


@pytest.mark.canary("fznet")
def test_canary_v010_fznet(tmp_path, monkeypatch):
    _run_isolated_lifecycle("fznet", tmp_path, monkeypatch)


def _run_isolated_lifecycle(profile_name: str, tmp_path, monkeypatch) -> None:
    cfg_dir = tmp_path / "cfg"
    state_dir = tmp_path / "state"
    cfg_dir.mkdir()
    global_cfg_file = Config.load()._config_path
    if global_cfg_file and global_cfg_file.exists():
        (cfg_dir / "credentials.toml").write_text(global_cfg_file.read_text(encoding="utf-8"), encoding="utf-8")
    monkeypatch.setenv("RUNLEDGER_CONFIG_DIR", str(cfg_dir))
    monkeypatch.setenv("RUNLEDGER_STATE_DIR", str(state_dir))
    monkeypatch.delenv("RUNLEDGER_CONFIG_FILE", raising=False)

    cfg = Config.load().get_cluster(profile_name, require_explicit=True)
    assert cfg.mode == "ssh", f"Canary 默认验证 ssh 直连模式，当前 {profile_name} mode={cfg.mode}"

    run_tag = uuid.uuid4().hex[:10]
    env_root = os.environ.get(_env_key(profile_name), "").strip()

    probe_root = f'"{env_root}"' if env_root else '"$HOME/runledger-canary"'
    prep_root = _ssh_exec(cfg, f"mkdir -p {probe_root} && cd {probe_root} && pwd")
    assert prep_root.returncode == 0, f"无法创建远端隔离根目录: {prep_root.stderr}"
    resolved_root = prep_root.stdout.strip().splitlines()[-1].strip()
    remote_wd = f"{resolved_root}/rl-canary-{run_tag}"
    mkdir_res = _ssh_exec(cfg, f"mkdir -p '{remote_wd}'")
    assert mkdir_res.returncode == 0, f"无法创建隔离作业目录 {remote_wd}: {mkdir_res.stderr}"

    svc = RunService(config=Config.load())
    tracked_job_ids: list[str] = []
    try:
        doc = svc.doctor(cluster=profile_name, verify_remote=True)
        assert doc["local_config"]["mode"] == "ssh"

        part_directive = os.environ.get(
            f"RUNLEDGER_CANARY_PARTITION_{re.sub(r'[^A-Za-z0-9]', '_', profile_name).upper()}", ""
        ).strip()
        if not part_directive:
            part_directive = {"scnet": "Agent2", "fznet": "c7542"}.get(profile_name, "partCPU")
        prof_env_suffix = re.sub(r"[^A-Za-z0-9]", "_", profile_name).upper()
        account_directive = os.environ.get(f"RUNLEDGER_CANARY_ACCOUNT_{prof_env_suffix}", "").strip()
        extra_sbatch = os.environ.get("RUNLEDGER_CANARY_SBATCH_EXTRA", "").strip()
        acct_flag = f"--account={account_directive}" if account_directive else ""
        raw_script = f"{remote_wd}/raw_canary.sh"
        raw_prep = _ssh_exec(cfg, f"printf '#!/bin/bash\\nsleep 45\\n' > '{raw_script}'")
        assert raw_prep.returncode == 0
        raw_sub = _ssh_exec(
            cfg,
            f"cd '{remote_wd}' && sbatch --parsable --partition={part_directive} {acct_flag} {extra_sbatch} --time=2 --nodes=1 --ntasks=1 --cpus-per-task=1 --job-name=rl-raw-canary '{raw_script}'",
        )
        assert raw_sub.returncode == 0, f"裸 ssh sbatch 提交失败: {raw_sub.stderr or raw_sub.stdout}"
        raw_jid = raw_sub.stdout.strip().split(";")[0].splitlines()[0].strip()
        tracked_job_ids.append(raw_jid)

        # 非本账本作业必须可见且标 tracked_in_local_ledger=False，不能报 NOT_SUBMITTED
        raw_st = svc.status(raw_jid, cluster=profile_name)
        assert raw_st.get("tracked_in_local_ledger") is False
        assert raw_st.get("state") != "not_submitted"

        spec_dict = {
            "cluster": {"name": profile_name},
            "intent": {
                "command": "echo 'canary-artifact-ok' > canary_result.txt",
                "workdir": remote_wd,
                "expected_artifacts": [{"name": "canary_result", "path_pattern": "canary_result.txt"}],
            },
            "resources": {
                "cpu": 1,
                "memory_gb": 1,
                "time_limit_min": 2,
                "partition": part_directive,
                "job_name": "rl-rl-canary",
                **({"account": account_directive} if account_directive else {}),
            },
        }
        prev = svc.preview_submit(cluster=profile_name, spec_dict=spec_dict)
        assert "approval_digest" in prev

        sub = svc.submit(approval_digest=prev["approval_digest"], cluster=profile_name)
        assert sub["success"] is True, sub
        jid, aid = sub["job_id"], sub["attempt_id"]
        tracked_job_ids.append(jid)

        # 幂等防重：同一 digest 重放不增加调度器提交
        replay = svc.submit(approval_digest=prev["approval_digest"], cluster=profile_name)
        assert replay["job_id"] == jid and replay["attempt_id"] == aid
        assert "replayed_approval_digest" in replay["warnings"]

        terminal_or_evidence = {"finished_unverified", "completed_unvalidated", "succeeded", "failed", "timeout"}
        last_rec = None
        saw_finished = False
        for _ in range(30):
            time.sleep(3)
            last_rec = svc.reconcile(aid, cluster=profile_name)
            if last_rec["state"] in terminal_or_evidence:
                saw_finished = True
                break

        if saw_finished:
            val = svc.validate(aid, cluster=profile_name)
            assert val["state"] == "succeeded", f"产物验收未通过: {val}"
            assert val["artifact_state"] == "VALID"
            print(f"[CANARY PASS][{profile_name}] 全闭环完成并验收通过 job_id={jid} attempt={aid} state={val['state']}")
        else:
            assert last_rec is not None and last_rec["job_id"] == jid
            assert last_rec["state"] in ("queued", "running", "needs_reconcile", "submission_unknown"), last_rec
            pc = svc.preview_cancel(jid, cluster=profile_name)
            assert pc["success"] is True
            c_res = svc.cancel(approval_digest=pc["preview"]["approval_digest"], cluster=profile_name)
            assert c_res["cancel_requested"] is True, c_res
            time.sleep(3)
            st_after = svc.status(jid, cluster=profile_name)
            live = st_after.get("live_slurm") or {}
            live_state = live.get("slurm_state")
            assert live_state in (None, "CANCELLED", "COMPLETING") or live.get("found") is False, (
                f"取消后实时队列状态异常: {st_after}"
            )
            print(f"[CANARY PASS][{profile_name}] 提交/幂等/对账/取消闭环通过（观察窗内仍在排队，未强判产物成功） job_id={jid} live_after_cancel={live_state}")

        pc_raw = svc.preview_cancel(raw_jid, cluster=profile_name)
        c_raw = svc.cancel(approval_digest=pc_raw["preview"]["approval_digest"], cluster=profile_name)
        if c_raw["success"] is False:
            assert c_raw.get("error") in ("not_active", None) or c_raw.get("state") is None
    finally:
        for jid in tracked_job_ids:
            if jid and str(jid).isdigit():
                _ssh_exec(cfg, f"scancel {jid} 2>/dev/null || true", timeout=20)
        if remote_wd.startswith(resolved_root.rstrip("/") + "/rl-canary-") and resolved_root:
            _ssh_exec(cfg, f"rm -rf -- '{remote_wd}'", timeout=20)

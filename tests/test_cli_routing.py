"""CLI external behavior tests via real `python -m runledger.cli` subprocesses.

Asserts user-observable outcomes: stdout/stderr, JSON parsability, exit codes,
target cluster routing, preview/execute parity, persistent approval digests,
ID-type dispatch, and actual simulated scheduler sbatch call counts.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from fake_cluster import FakeClusterEnv

REPO_ROOT = Path(__file__).resolve().parents[1]


def _write_cluster_config(tmp_path: Path) -> Path:
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir(exist_ok=True)
    (cfg_dir / "credentials.toml").write_text(
        'default = "one"\n\n'
        '[clusters.one]\nhost = "one.invalid"\nuser = "u1"\nmode = "ssh"\n\n'
        '[clusters.two]\nhost = "two.invalid"\nuser = "u2"\nmode = "ssh"\n',
        encoding="utf-8",
    )
    return cfg_dir


def _run_cli(args: list[str], tmp_path: Path, fc: FakeClusterEnv, cfg_dir: Path | None = None) -> subprocess.CompletedProcess:
    cfg_dir = cfg_dir or (tmp_path / "cfg")
    env = dict(os.environ)
    env.update(fc.env_overrides())
    env["PYTHONPATH"] = str(REPO_ROOT)
    env["RUNLEDGER_CONFIG_DIR"] = str(cfg_dir)
    env["RUNLEDGER_STATE_DIR"] = str(tmp_path / "state")
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return subprocess.run(
        [sys.executable, "-B", "-m", "runledger.cli", *args],
        cwd=str(tmp_path), env=env, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
    )


def _write_toml_spec(tmp_path: Path, cluster_name: str = "two") -> Path:
    work = tmp_path / "fc" / "remote_fs" / "data" / "job-abc"
    work.mkdir(parents=True, exist_ok=True)
    spec = tmp_path / "spec.toml"
    spec.write_text(
        f'[cluster]\nname = "{cluster_name}"\n\n'
        '[intent]\ncommand = "python train.py --epochs 1"\nworkdir = "/data/job-abc"\n\n'
        '[[intent.expected_artifacts]]\nname = "model"\npath_pattern = "model.txt"\n\n'
        '[resources]\ncpu = 4\nmemory_gb = 8\npartition = "partCPU"\njob_name = "cli-demo"\n',
        encoding="utf-8",
    )
    return spec


@pytest.fixture
def cli_env(tmp_path):
    fc = FakeClusterEnv(tmp_path / "fc")
    cfg_dir = _write_cluster_config(tmp_path)
    return tmp_path, fc, cfg_dir


def test_structured_toml_dry_run_compiles_plan_without_remote_calls(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    spec = _write_toml_spec(tmp_path)
    res = _run_cli(["--json", "submit", str(spec)], tmp_path, fc, cfg_dir)
    assert res.returncode == 0, res.stderr
    data = json.loads(res.stdout)
    assert data["dry_run"] is True and data["cluster"] == "two"
    assert "plan_hash" in data and len(data["plan_hash"]) == 64
    assert len(data["plan"]["script_sha256"]) == 64
    assert "#SBATCH --job-name=cli-demo" in data["plan"]["script"]
    assert "#SBATCH --cpus-per-task=4" in data["plan"]["script"]
    assert fc.sbatch_call_count() == 0
    assert not (fc.root / "ssh_calls.jsonl").exists(), "dry-run must not start any SSH"


def test_preview_and_yes_execution_use_same_plan_and_idempotency(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    spec = _write_toml_spec(tmp_path)
    preview = _run_cli(["--json", "submit", str(spec), "--cluster", "two"], tmp_path, fc, cfg_dir)
    assert preview.returncode == 0
    plan_hash = json.loads(preview.stdout)["plan_hash"]
    assert len(plan_hash) == 64

    exec1 = _run_cli(["submit", str(spec), "--cluster", "two", "--yes", "--json"], tmp_path, fc, cfg_dir)
    assert exec1.returncode == 0, exec1.stderr + exec1.stdout
    r1 = json.loads(exec1.stdout)
    assert r1["success"] is True and r1["outcome"] == "submitted"
    assert r1["job_id"] == "80000"
    assert fc.sbatch_call_count() == 1

    exec2 = _run_cli(["submit", str(spec), "--yes", "--json", "--cluster", "two"], tmp_path, fc, cfg_dir)
    assert exec2.returncode == 0, exec2.stderr
    r2 = json.loads(exec2.stdout)
    assert r2["outcome"] == "reused" and r2["attempt_id"] == r1["attempt_id"]
    assert fc.sbatch_call_count() == 1


@pytest.mark.parametrize("position", ["before", "after"])
def test_global_flags_work_before_or_after_subcommand(cli_env, position):
    tmp_path, fc, cfg_dir = cli_env
    fc.save_jobs({
        "88888": {"job_id": "88888", "state": "RUNNING", "comment": "", "name": "route-check", "partition": "partCPU", "reason": "None"},
    })
    argv = ["--json", "--cluster", "two", "status", "88888"] if position == "before" else ["status", "88888", "--cluster", "two", "--json"]
    res = _run_cli(argv, tmp_path, fc, cfg_dir)
    assert res.returncode == 0, res.stderr
    data = json.loads(res.stdout)
    assert data["job_id"] == "88888"


def test_conflicting_cluster_selection_fails_before_any_remote_call(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    spec = _write_toml_spec(tmp_path, cluster_name="two")
    res = _run_cli(["--cluster", "one", "submit", str(spec), "--yes"], tmp_path, fc, cfg_dir)
    assert res.returncode == 4
    assert "冲突" in res.stderr
    assert fc.sbatch_call_count() == 0
    assert not (fc.root / "ssh_calls.jsonl").exists()

    res2 = _run_cli(["--cluster=one", "status", "123", "--cluster=two"], tmp_path, fc, cfg_dir)
    assert res2.returncode == 4
    assert not (fc.root / "ssh_calls.jsonl").exists()


def test_force_and_unimplemented_flags_rejected(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    spec = _write_toml_spec(tmp_path)
    for extra in (["--force"], ["--reason", "retry"]):
        res = _run_cli(["submit", str(spec), "--cluster", "two", "--yes", *extra], tmp_path, fc, cfg_dir)
        assert res.returncode == 4
    assert fc.sbatch_call_count() == 0


def test_status_distinguishes_job_id_attempt_id_and_unknown_attempt(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    fc.save_jobs({
        "74430": {"job_id": "74430", "state": "RUNNING", "comment": "", "name": "bare-ssh-job", "partition": "partGPU", "reason": "None"},
    })
    res = _run_cli(["status", "74430", "--json", "--cluster", "two"], tmp_path, fc, cfg_dir)
    assert res.returncode == 0, res.stderr
    data = json.loads(res.stdout)
    assert data["slurm_state"] == "RUNNING" and data["found"] is True
    assert data["tracked_in_local_ledger"] is False

    spec = _write_toml_spec(tmp_path)
    sub = json.loads(_run_cli(["submit", str(spec), "--yes", "--json"], tmp_path, fc, cfg_dir).stdout)
    aid = sub["attempt_id"]
    by_job = json.loads(_run_cli(["status", sub["job_id"], "--json"], tmp_path, fc, cfg_dir).stdout)
    by_aid = json.loads(_run_cli(["status", aid, "--json"], tmp_path, fc, cfg_dir).stdout)
    assert by_job["attempt_id"] == aid and by_aid["attempt_id"] == aid
    assert by_job["tracked_in_local_ledger"] is True

    unknown = _run_cli(["status", "11111111-1111-1111-1111-111111111111", "--json"], tmp_path, fc, cfg_dir)
    udata = json.loads(unknown.stdout)
    assert udata["state"] is None
    assert udata["state"] != "not_submitted"


def test_unknown_submission_exit_code_3_and_reconcile_never_resubmits(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    fc.set_scenario(drop_response_for_action="submit")
    spec = _write_toml_spec(tmp_path)
    res = _run_cli(["submit", str(spec), "--yes", "--json"], tmp_path, fc, cfg_dir)
    assert res.returncode == 3, (res.returncode, res.stdout, res.stderr)
    data = json.loads(res.stdout)
    assert data["state"] == "submission_unknown"
    aid = data["attempt_id"]
    assert fc.sbatch_call_count() == 1

    rec = _run_cli(["reconcile", aid, "--json"], tmp_path, fc, cfg_dir)
    assert rec.returncode == 0, rec.stderr + rec.stdout
    rdata = json.loads(rec.stdout)
    assert rdata["job_id"] == "80000"
    assert fc.sbatch_call_count() == 1


def test_cancel_and_doctor_and_config_and_removed_commands(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    fc.save_jobs({
        "9001": {"job_id": "9001", "state": "RUNNING", "comment": "", "name": "j1", "partition": "partCPU", "reason": "None"},
    })
    doc = _run_cli(["doctor", "--local", "--cluster", "one", "--json"], tmp_path, fc, cfg_dir)
    assert doc.returncode == 0, doc.stderr
    assert json.loads(doc.stdout)["process_loaded"]["package_version"]
    assert not (fc.root / "ssh_calls.jsonl").exists()

    bad_cancel = _run_cli(["cancel", "not-a-target", "--json"], tmp_path, fc, cfg_dir)
    assert bad_cancel.returncode in (1, 4)
    assert fc.jobs()["9001"]["state"] == "RUNNING"

    ok_cancel = _run_cli(["cancel", "9001", "--json"], tmp_path, fc, cfg_dir)
    assert ok_cancel.returncode == 0, ok_cancel.stderr + ok_cancel.stdout
    assert json.loads(ok_cancel.stdout)["confirmed"] is True

    chk = _run_cli(["config", "check", "--json"], tmp_path, fc, cfg_dir)
    assert chk.returncode == 0 and json.loads(chk.stdout)["ok"] is True

    for removed in ("deliver", "logs", "collect", "resolve", "show", "artifacts"):
        r = _run_cli([removed], tmp_path, fc, cfg_dir)
        assert r.returncode == 4, f"{removed} should be pruned, got {r.returncode}"


def test_watch_rejects_non_numeric_and_does_not_report_running_as_done(cli_env):
    tmp_path, fc, cfg_dir = cli_env
    res = _run_cli(["watch", "abc", "--cluster", "two"], tmp_path, fc, cfg_dir)
    assert res.returncode == 4

    fc.save_jobs({
        "600": {"job_id": "600", "state": "RUNNING", "comment": "", "name": "longjob", "partition": "partCPU", "reason": "None"},
    })
    w = _run_cli(["watch", "600", "--interval", "0.05", "--timeout", "0.2", "--json", "--cluster", "two"], tmp_path, fc, cfg_dir)
    assert w.returncode == 3, (w.returncode, w.stdout, w.stderr)
    data = json.loads(w.stdout)
    assert data["timed_out"] is True
    assert data["all_succeeded"] is False

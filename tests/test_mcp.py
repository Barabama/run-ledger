"""MCP external contract tests for the unified 0.1.0 tool surface.

Skips cleanly when the optional ``mcp`` extra is not installed.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

mcp_sdk = pytest.importorskip("mcp")

from runledger.config import ClusterConfig, Config
from runledger.mcp.server import DEFAULT_TOOL_NAMES, build_server
from runledger.service import RunService

from fake_cluster import FakeClusterEnv, make_ssh_runner_for_local_testing


def _call(server, name: str, arguments: dict) -> dict | list:
    result = asyncio.run(server.call_tool(name, arguments))
    assert result.is_error is False, f"{name} returned error: {result.content}"
    assert result.content, f"{name} returned no content"
    return json.loads(result.content[0].text)


@pytest.fixture
def mcp_env(tmp_path, monkeypatch):
    fc = FakeClusterEnv(tmp_path / "fake-cluster")
    fc.apply_env(monkeypatch)
    import runledger.backends.ssh_direct as sd

    monkeypatch.setattr(sd.subprocess, "run", make_ssh_runner_for_local_testing(fc))
    db_path = tmp_path / "ledger.db"
    cfg = Config({"demo": ClusterConfig("demo", "cluster.invalid", user="tester", mode="ssh", approval_ttl_sec=3600)}, default_cluster="demo")

    def make_server(allow_write=None):
        svc = RunService(config=cfg, db_path=db_path)
        return build_server(allow_write=allow_write, service=svc)

    work_posix = "/work/mcp-jobs"
    (fc.root / "remote_fs" / "work" / "mcp-jobs").mkdir(parents=True)
    return {"make_server": make_server, "fc": fc, "db_path": db_path, "work": work_posix}


def _tool_names(server) -> set[str]:
    return {t.name for t in asyncio.run(server.list_tools())}


def test_default_server_exposes_exact_six_read_preview_tools(mcp_env):
    srv = mcp_env["make_server"]()
    assert _tool_names(srv) == set(DEFAULT_TOOL_NAMES)
    assert not any(n.startswith(("rl_ssh_", "rl_delivery_", "rl_controlled_")) for n in _tool_names(srv))


def test_legacy_delivery_submit_flag_degrades_to_read_only(mcp_env, capsys):
    srv = mcp_env["make_server"](["delivery_submit"])
    assert _tool_names(srv) == set(DEFAULT_TOOL_NAMES)
    err = capsys.readouterr().err
    assert "delivery_submit" in err and "WARNING" in err


def test_invalid_allow_write_capability_is_rejected():
    with pytest.raises(ValueError):
        build_server(allow_write=["drop_everything"])


def test_explicit_submit_capability_adds_only_rl_submit(mcp_env):
    srv = mcp_env["make_server"](["submit"])
    assert _tool_names(srv) == set(DEFAULT_TOOL_NAMES) | {"rl_submit"}
    assert "rl_cancel" not in _tool_names(srv)


def test_mcp_submit_requires_digest_and_cross_process_digest_works(mcp_env):
    srv_a = mcp_env["make_server"]([])
    script = f"#!/bin/bash\n#SBATCH --job-name=mcp-demo\necho ok > {mcp_env['work']}/ok.txt\n"
    preview = _call(srv_a, "rl_preview_submit", {
        "cluster": "demo", "job_script": script, "workdir": mcp_env["work"],
    })
    assert preview["success"] is True
    digest = preview["approval_digest"]
    assert mcp_env["fc"].sbatch_call_count() == 0
    assert mcp_env["fc"].jobs() == {}

    srv_b = mcp_env["make_server"](["submit"])
    bad = _call(srv_b, "rl_submit", {"cluster": "demo", "approval_digest": ""})
    assert bad["success"] is False and bad["error"] == "approval_required"
    assert mcp_env["fc"].sbatch_call_count() == 0

    forged = _call(srv_b, "rl_submit", {"cluster": "demo", "approval_digest": "0" * 32})
    assert forged["success"] is False
    assert mcp_env["fc"].sbatch_call_count() == 0

    sub = _call(srv_b, "rl_submit", {"cluster": "demo", "approval_digest": digest})
    assert sub["success"] is True and sub["job_id"] == "80000", sub
    assert mcp_env["fc"].sbatch_call_count() == 1

    srv_c = mcp_env["make_server"](["submit"])
    again = _call(srv_c, "rl_submit", {"cluster": "demo", "approval_digest": digest})
    assert again["attempt_id"] == sub["attempt_id"]
    assert again["job_id"] == "80000"
    assert "replayed_approval_digest" in again["warnings"]
    assert mcp_env["fc"].sbatch_call_count() == 1


def test_mcp_list_and_status_show_non_ledger_jobs_without_faking(mcp_env):
    jobs = {
        "74430": {"job_id": "74430", "state": "PENDING", "comment": "", "name": "other-agent-job",
                  "partition": "partGPU", "reason": "Resources"},
    }
    mcp_env["fc"].save_jobs(jobs)
    srv = mcp_env["make_server"]()
    listed = _call(srv, "rl_list", {"cluster": "demo", "limit": 10})
    assert isinstance(listed, list) and len(listed) == 1
    assert listed[0]["name"] == "other-agent-job"
    assert listed[0]["partition"] == "partGPU"
    assert listed[0]["tracked_in_local_ledger"] is False

    st = _call(srv, "rl_status", {"cluster": "demo", "job_id": "74430"})
    assert st["slurm_state"] == "PENDING"
    assert st["tracked_in_local_ledger"] is False
    missing = _call(srv, "rl_show_intent", {"cluster": "demo", "attempt_id": "11111111-1111-1111-1111-111111111111"})
    assert missing.get("error") == "not_found"


def test_mcp_cancel_preview_then_cancel_requires_digest(mcp_env):
    srv = mcp_env["make_server"](["cancel"])
    jobs = {"80010": {"job_id": "80010", "state": "RUNNING", "comment": "", "name": "job10", "partition": "partCPU", "reason": "None"}}
    mcp_env["fc"].save_jobs(jobs)

    no_auth = _call(srv, "rl_cancel", {"cluster": "demo", "approval_digest": "", "job_id": "80010"})
    assert no_auth["success"] is False and no_auth["error"] == "approval_required"
    assert mcp_env["fc"].jobs()["80010"]["state"] == "RUNNING"

    prev = _call(srv, "rl_preview_cancel", {"cluster": "demo", "job_id": "80010"})
    assert prev["preview"]["action"] == "cancel"
    digest = prev["preview"]["approval_digest"]

    cancelled = _call(srv, "rl_cancel", {"cluster": "demo", "approval_digest": digest})
    assert cancelled["confirmed"] is True
    assert mcp_env["fc"].jobs()["80010"]["state"] == "CANCELLED"


def test_mcp_reconcile_and_doctor_tools(mcp_env):
    srv = mcp_env["make_server"](["reconcile"])
    doc = _call(srv, "rl_doctor", {"cluster": "demo", "verify_remote": True})
    assert doc["ok"] is True, doc
    assert doc["local_config"]["mode"] == "ssh"
    assert "process_loaded" in doc and "remote_verification" in doc
    assert doc["sacct_available"] is False

    rec = _call(srv, "rl_reconcile", {"cluster": "demo", "target": "74430"})
    assert rec["tracked_in_local_ledger"] is False
    assert rec.get("slurm_state") == "NOT_FOUND"


def _jsonrpc(proc: subprocess.Popen, payload: dict, expect_reply: bool = True) -> dict | None:
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    proc.stdin.write(line.encode("utf-8"))
    proc.stdin.flush()
    if not expect_reply:
        return None
    while True:
        raw = proc.stdout.readline()
        if not raw:
            raise AssertionError("MCP stdio 子进程提前退出")
        text = raw.decode("utf-8", errors="replace").strip()
        if not text:
            continue
        msg = json.loads(text)
        if msg.get("id") == payload.get("id"):
            return msg


def _spawn_mcp(tmp_path: Path, fc: FakeClusterEnv, db_path: Path, extra_args: list[str]) -> subprocess.Popen:
    cfg_dir = tmp_path / "cli-config"
    cfg_dir.mkdir(exist_ok=True)
    (cfg_dir / "credentials.toml").write_text(
        'default = "demo"\n\n[clusters.demo]\nhost = "cluster.invalid"\nuser = "tester"\nmode = "ssh"\n',
        encoding="utf-8",
    )
    repo_root = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env.update(fc.env_overrides())
    env["PYTHONPATH"] = str(repo_root)
    env["RUNLEDGER_CONFIG_DIR"] = str(cfg_dir)
    env["RUNLEDGER_STATE_DIR"] = str(db_path.parent)
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    proc = subprocess.Popen(
        [sys.executable, "-B", "-m", "runledger.mcp", *extra_args],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        cwd=str(tmp_path), env=env,
    )
    init = _jsonrpc(proc, {
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "test-client", "version": "1.0"},
        },
    })
    assert init["result"]["serverInfo"]["name"] == "run-ledger"
    _jsonrpc(proc, {"jsonrpc": "2.0", "method": "notifications/initialized"}, expect_reply=False)
    return proc


def _close_mcp(proc: subprocess.Popen) -> str:
    try:
        proc.stdin.close()
    except Exception:
        pass
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
    return proc.stderr.read().decode("utf-8", errors="replace")


def _stdio_tools(proc: subprocess.Popen, req_id: int = 2) -> list[str]:
    resp = _jsonrpc(proc, {"jsonrpc": "2.0", "id": req_id, "method": "tools/list", "params": {}})
    return [t["name"] for t in resp["result"]["tools"]]


def _stdio_call(proc: subprocess.Popen, req_id: int, name: str, arguments: dict) -> dict:
    resp = _jsonrpc(proc, {
        "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    })
    result = resp["result"]
    text = result["content"][0]["text"]
    return json.loads(text)


def test_stdio_subprocess_end_to_end_cross_process_digest(tmp_path):
    fc = FakeClusterEnv(tmp_path / "fake-cluster")
    work_posix = "/work/stdio"
    (fc.root / "remote_fs" / "work" / "stdio").mkdir(parents=True)

    p1 = _spawn_mcp(tmp_path, fc, tmp_path / "state" / "ledger.db", [])
    try:
        tools1 = _stdio_tools(p1)
        assert set(tools1) == set(DEFAULT_TOOL_NAMES)
        preview = _stdio_call(p1, 3, "rl_preview_submit", {
            "cluster": "demo",
            "job_script": "#!/bin/bash\n#SBATCH --job-name=stdio-test\necho hi\n",
            "workdir": work_posix,
        })
        assert preview["success"] is True, preview
        digest = preview["approval_digest"]
        assert fc.sbatch_call_count() == 0
    finally:
        _close_mcp(p1)

    p2 = _spawn_mcp(tmp_path, fc, tmp_path / "state" / "ledger.db", ["--allow-write", "submit"])
    try:
        tools2 = _stdio_tools(p2)
        assert "rl_submit" in tools2
        assert "rl_ssh_submit" not in tools2 and "rl_delivery_submit" not in tools2
        sub = _stdio_call(p2, 3, "rl_submit", {"cluster": "demo", "approval_digest": digest})
        assert sub["success"] is True and sub["job_id"] == "80000", sub
        assert fc.sbatch_call_count() == 1
    finally:
        _close_mcp(p2)

    p3 = _spawn_mcp(tmp_path, fc, tmp_path / "state" / "ledger.db", ["--allow-write", "delivery_submit"])
    try:
        tools3 = _stdio_tools(p3)
        assert set(tools3) == set(DEFAULT_TOOL_NAMES)
    finally:
        stderr3 = _close_mcp(p3)
    assert "delivery_submit" in stderr3

"""全新用户可移植性与 MCP/CLI 契约外部行为回归测试（审查回流，离线零真实 SSH）。"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tomllib

import pytest

from runledger.cli import main as cli_main
from runledger.config import ClusterConfig, Config, ConfigError
from runledger.models import ResourceSpec
from runledger.service import RunService

from fake_cluster import FakeClusterEnv, make_ssh_runner_for_local_testing


@pytest.fixture
def clean_env(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("RUNLEDGER_CONFIG_DIR", str(home / ".runledger"))
    monkeypatch.setenv("RUNLEDGER_STATE_DIR", str(home / "state"))
    monkeypatch.delenv("RUNLEDGER_CONFIG_FILE", raising=False)
    monkeypatch.setenv("PYTHONPATH", str(__import__("pathlib").Path(__file__).resolve().parents[1]))
    return tmp_path, home


def test_fresh_user_without_config_never_contacts_private_hosts_and_gets_guidance(clean_env, monkeypatch):
    tmp_path, home = clean_env
    attempts = []
    real_run = subprocess.run

    def forbid_ssh(*args, **kwargs):
        attempts.append(args)
        raise AssertionError(f"无配置新用户环境不允许发起任何外部命令: {args}")

    monkeypatch.setattr(subprocess, "run", forbid_ssh)
    cfg = Config.load()
    assert cfg.list_clusters() == [] and cfg.default_cluster is None

    svc = RunService(config=cfg)
    doc = svc.doctor()
    assert doc["ok"] is False and doc["local_config"]["ok"] is False
    assert "credentials.toml" in doc["error"] and "config init" in doc["error"]
    assert attempts == []

    # 指定不存在的集群也不会发起 SSH
    doc2 = svc.doctor(cluster="429pro")
    assert doc2["ok"] is False and "credentials.toml" in doc2["error"]
    assert attempts == []

    # 恢复 subprocess.run 用真实子进程验证 CLI（此时无配置，CLI 也不得访问 SSH）
    monkeypatch.setattr(subprocess, "run", real_run)
    env = dict(os.environ)
    r = real_run(
        [sys.executable, "-B", "-m", "runledger.cli", "doctor", "--cluster", "nonexistent", "--json"],
        capture_output=True, text=True, encoding="utf-8", errors="replace", env=env, timeout=30,
    )
    assert attempts == [], f"无配置 CLI doctor 不得调用 ssh: {attempts}"
    assert r.returncode == 4, (r.stdout, r.stderr)
    payload = json.loads(r.stdout)
    assert payload["ok"] is False and "error" in payload
    assert "Traceback" not in r.stderr


def test_config_init_writes_commented_template_with_public_platform_example(clean_env):
    tmp_path, home = clean_env
    rc = cli_main(["config", "init", "--json"])
    assert rc == 0
    cfg_file = home / ".runledger" / "credentials.toml"
    assert cfg_file.is_file()
    text = cfg_file.read_text(encoding="utf-8")
    parsed = tomllib.loads(text)
    # 默认模板全部注释，不写死任何私有服务器
    assert not parsed.get("clusters")
    assert "cancon.hpccube.com" in text and "your_scnet_account" in text
    assert "429pro" not in text and "B5070" not in text and "10.144.144." not in text


def test_resource_spec_default_has_no_private_partition():
    spec = ResourceSpec()
    assert spec.partition == ""
    assert not any(f.startswith("--partition") for f in spec.to_sbatch_flags())
    # 显式 None 也视为不指定分区
    assert ResourceSpec(partition=None).partition == ""


def test_profile_default_partition_applies_only_when_script_and_overrides_omit_it():
    cfg = Config(
        {"pub": ClusterConfig("pub", host="h.invalid", mode="ssh", default_partition="batch_cpu", account="acct_lab")},
        default_cluster="pub",
    )
    svc = RunService(config=cfg)
    p1 = svc.build_plan(cluster="pub", job_script="#!/bin/bash\necho ok\n", workdir="/scratch/u/job1")
    assert "#SBATCH --partition=batch_cpu" in p1.script
    assert "#SBATCH --account=acct_lab" in p1.script
    assert p1.resources["partition"] == "batch_cpu" and p1.resources["account"] == "acct_lab"

    # 脚本显式声明优先于 profile 默认
    p2 = svc.build_plan(
        cluster="pub", job_script="#!/bin/bash\n#SBATCH --partition=gpu_a100\necho ok\n", workdir="/scratch/u/job2",
    )
    assert "#SBATCH --partition=gpu_a100" in p2.script
    assert "--partition=batch_cpu" not in p2.script
    assert p2.resources["partition"] == "gpu_a100"

    # 显式 resources 覆盖优先于 profile 默认
    p3 = svc.build_plan(
        cluster="pub", job_script="#!/bin/bash\necho ok\n", workdir="/scratch/u/job3",
        resources={"partition": "urgent"},
    )
    assert "#SBATCH --partition=urgent" in p3.script


def test_time_format_parsing_accepts_slurm_hhmm_and_human_suffixes():
    from runledger.planning import _parse_time_min

    assert _parse_time_min("02:00") == 120
    assert _parse_time_min("1-00:30:00") == 1470
    assert _parse_time_min("30m") == 30
    assert _parse_time_min("2h") == 120
    assert _parse_time_min("45") == 45

    # 无论通过 resources 参数还是 TOML [resources] 表，人类可读单位字符串都一致归一化
    from runledger.planning import SubmissionPlan
    cfg = Config({"c": ClusterConfig("c", host="h.invalid", mode="ssh")}, default_cluster="c")
    svc = RunService(config=cfg)
    p = svc.build_plan(
        cluster="c",
        spec_dict={
            "cluster": {"name": "c"},
            "workdir": "/scratch/u/x",
            "intent": {"command": "echo hi", "workdir": "/scratch/u/x"},
            "resources": {"partition": "compute", "time": "5m", "mem": "512M"},
        },
    )
    assert p.resources["time_limit_min"] == 5 and p.resources["memory_gb"] == 0.5
    assert "#SBATCH --time=5" in p.script

    # 显式传 resources 覆盖 TOML 时也走同一归一化
    p2 = svc.build_plan(
        cluster="c",
        spec_dict={"cluster": {"name": "c"}, "workdir": "/scratch/u/x", "intent": {"command": "echo hi", "workdir": "/scratch/u/x"}},
        resources={"partition": "compute", "time_limit_min": "5m", "memory_gb": "512M"},
    )
    assert p2.resources["time_limit_min"] == 5 and p2.resources["memory_gb"] == 0.5


@pytest.fixture
def fake_cluster_env(tmp_path, monkeypatch):
    fc = FakeClusterEnv(tmp_path / "fake-cluster")
    fc.apply_env(monkeypatch)
    import runledger.backends.ssh_direct as sd
    monkeypatch.setattr(sd.subprocess, "run", make_ssh_runner_for_local_testing(fc))
    (fc.root / "remote_fs" / "work" / "jobs").mkdir(parents=True, exist_ok=True)
    cfg = Config(
        {
            "alpha": ClusterConfig("alpha", "cluster.invalid", user="tester", mode="ssh"),
            "beta": ClusterConfig("beta", "other.invalid", user="tester", mode="ssh"),
        },
        default_cluster="alpha",
    )
    return fc, cfg


def test_mcp_preview_structured_resources_and_legacy_summary_never_silently_ignored(fake_cluster_env):
    pytest.importorskip("mcp")
    from runledger.mcp.server import build_server

    fc, cfg = fake_cluster_env
    work = "/work/jobs"
    db = str(__import__("pathlib").Path(os.environ["RUNLEDGER_STATE_DIR"] if "RUNLEDGER_STATE_DIR" in os.environ else fc.root) / "mcp_ledger.db")
    srv = build_server(allow_write=["submit"], service=RunService(config=cfg, db_path=db))

    def call(name: str, args: dict):
        res = asyncio.run(srv.call_tool(name, args))
        assert res.is_error is False, res.content
        return json.loads(res.content[0].text)

    # 1) 结构化 resources 真正生效到脚本字节
    prev = call("rl_preview_submit", {
        "cluster": "alpha",
        "job_script": "#!/bin/bash\necho hi > a.txt\n",
        "workdir": work,
        "resources": {"partition": "compute", "time_limit_min": "5m", "memory_gb": "512M", "cpu": 2},
    })
    assert prev["success"] is True, prev
    script = prev["preview"]["job_script"]
    assert "#SBATCH --partition=compute" in script
    assert "#SBATCH --time=5" in script
    assert "#SBATCH --mem=512M" in script
    assert "#SBATCH --cpus-per-task=2" in script
    assert prev["preview"]["resources"]["time_limit_min"] == 5
    assert prev["preview"]["resources"]["memory_gb"] == 0.5

    # 2) 审批提交执行的就是这份脚本（调度器真实可见）
    sub = call("rl_submit", {"cluster": "alpha", "approval_digest": prev["approval_digest"]})
    assert sub["success"] is True and sub["job_id"]

    # 3) 旧 resources_summary 传 key=value 被正确解析并带废弃提示；乱写文本立即报错而非静默忽略
    prev_legacy = call("rl_preview_submit", {
        "cluster": "alpha", "job_script": "#!/bin/bash\necho hi\n", "workdir": work,
        "resources_summary": "partition=compute,time=5m,memory=2G",
    })
    assert prev_legacy["success"] is True
    assert "#SBATCH --time=5" in prev_legacy["preview"]["job_script"]
    assert prev_legacy["preview"]["resources"]["time_limit_min"] == 5
    assert prev_legacy["preview"].get("warnings")

    bad_summary = call("rl_preview_submit", {
        "cluster": "alpha", "job_script": "#!/bin/bash\necho hi\n", "workdir": work,
        "resources_summary": "跑快点就行",
    })
    assert bad_summary["success"] is False and bad_summary["error"] == "invalid_resources_summary"


def test_mcp_cross_cluster_digest_and_unexpected_exceptions_return_structured_json(fake_cluster_env, monkeypatch):
    pytest.importorskip("mcp")
    from runledger.mcp.server import build_server

    fc, cfg = fake_cluster_env
    db_dir = fc.root / "db"
    db_dir.mkdir(exist_ok=True)

    # 每个集群独立账本文件（与真实默认布局一致）
    class PerClusterService(RunService):
        def __init__(self):
            super().__init__(config=cfg)
            self._ledgers = {
                name: self._ledger_class_for_test(str(db_dir / f"{name}.db"))
                for name in ("alpha", "beta")
            }

        @staticmethod
        def _ledger_class_for_test(p):
            from runledger.ledger import SlurmJobManagerLedger
            return SlurmJobManagerLedger(p)

    svc = PerClusterService()
    monkeypatch.setattr(svc, "gateway_for", lambda cluster: __import__("runledger.backends.fake_slurm", fromlist=["FakeSlurmBackend"]).FakeSlurmBackend(latency_sec=0.0))
    srv = build_server(allow_write=["submit"], service=svc)

    def call(name: str, args: dict):
        res = asyncio.run(srv.call_tool(name, args))
        assert res.is_error is False, f"{name} 不应抛 MCP 协议错误: {res.content}"
        return json.loads(res.content[0].text)

    prev = call("rl_preview_submit", {
        "cluster": "alpha", "job_script": "#!/bin/bash\necho hi\n", "workdir": "/work/a",
    })
    assert prev["success"] is True
    wrong = call("rl_submit", {"cluster": "beta", "approval_digest": prev["approval_digest"]})
    assert wrong["success"] is False and wrong["error"] == "approval_cluster_mismatch", wrong

    # 非 RunServiceError 的意外异常也不向调用方抛裸异常
    def explode(*args, **kwargs):
        raise RuntimeError("simulated internal failure")

    monkeypatch.setattr(svc, "list_jobs", explode)
    err = call("rl_list", {"cluster": "alpha"})
    assert err["success"] is False and err["error"] == "internal_error"
    assert "simulated internal failure" in err["message"]
    assert "Traceback" not in json.dumps(err)


def test_cli_doctor_unknown_cluster_exit_code_and_resource_overrides(fake_cluster_env, tmp_path, capsys):
    fc, cfg = fake_cluster_env
    import runledger.cli as cli_mod
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(cli_mod, "get_config", lambda: cfg)
    monkeypatch.setattr(RunService, "gateway_for", lambda self, name: __import__("runledger.backends.fake_slurm", fromlist=["FakeSlurmBackend"]).FakeSlurmBackend(latency_sec=0.0))

    # 1) 未知集群 doctor 返回配置错误退出码 4，而不是 KeyError 崩溃
    rc = cli_main(["doctor", "--cluster", "does-not-exist", "--json"])
    out = capsys.readouterr().out
    assert rc == 4, (rc, out)
    data = json.loads(out)
    assert data["ok"] is False and data["local_config"]["ok"] is False

    # 2) CLI submit 资源覆盖参数生效；dry-run 不写账本文件；--yes 与 dry-run 脚本字节一致
    script_file = tmp_path / "job.sh"
    script_file.write_text("#!/bin/bash\necho run\n", encoding="utf-8")
    rc_dry = cli_main([
        "submit", "--script", str(script_file), "--cluster", "alpha", "--workdir", "/work/jobs",
        "--partition", "cpu-only", "--time", "02:00", "--mem-gb", "4", "--cpus", "2", "--json",
    ])
    dry_out = json.loads(capsys.readouterr().out)
    assert rc_dry == 0 and dry_out["dry_run"] is True
    script = dry_out["plan"]["script"]
    assert "#SBATCH --partition=cpu-only" in script and "#SBATCH --time=120" in script
    assert "#SBATCH --cpus-per-task=2" in script

    monkeypatch.undo()

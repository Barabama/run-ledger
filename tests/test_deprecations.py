"""向后兼容入口的 0.2.x 废弃警告与新入口无警告契约测试。"""

from __future__ import annotations

import warnings
from pathlib import Path

import pytest

from runledger.backends.fake_slurm import FakeSlurmBackend
from runledger.config import ClusterConfig, Config
from runledger.ledger import SlurmJobManagerLedger
from runledger.mcp.digest_store import DigestStore
from runledger.mcp.service import RunLedgerService
from runledger.mcp.tools.preview_tools import register_preview_tools
from runledger.mcp.tools.read_tools import register_read_tools
from runledger.models import Intent, ResourceSpec, SlurmConfig
from runledger.planning import SubmissionPlan
from runledger.service import RunService


@pytest.fixture(autouse=True)
def _isolated_runledger_env(tmp_path, monkeypatch):
    """隔离所有用户配置、状态目录与 HOME，确保不触碰真实用户账本。"""
    config_dir = tmp_path / "xdg_config"
    home_dir = tmp_path / "home"
    state_dir = tmp_path / "state"
    for directory in (config_dir, home_dir, state_dir):
        directory.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("RUNLEDGER_CONFIG_DIR", str(config_dir))
    monkeypatch.setenv("RUNLEDGER_CONFIG_FILE", str(config_dir / "config.toml"))
    monkeypatch.setenv("RUNLEDGER_STATE_DIR", str(state_dir))
    monkeypatch.setenv("HOME", str(home_dir))
    monkeypatch.setenv("USERPROFILE", str(home_dir))
    for name in ("XDG_CONFIG_HOME", "XDG_DATA_HOME"):
        monkeypatch.setenv(name, str(config_dir))


@pytest.fixture
def backend():
    return FakeSlurmBackend(latency_sec=0.0)


@pytest.fixture
def ledger(tmp_path, backend):
    return SlurmJobManagerLedger(str(tmp_path / "ledger.db"), backend)


@pytest.fixture
def intent():
    return Intent(command="echo hello", workdir="/tmp/work")


def test_ledger_submit_warns_and_supports_script_text(ledger, intent):
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        result = ledger.submit(intent, ResourceSpec(), "#!/bin/bash\necho hi\n")

    assert result.attempt_id
    assert result.job_id


def test_ledger_submit_command_warns(ledger, tmp_path):
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        config = SlurmConfig(cpu=1, memory=2048, gpu=0, time=10, partition="partCPU")
    script_path = tmp_path / "command_job.sh"

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        job_id = ledger.submit_command(
            "echo hello",
            config,
            workdir="/tmp/work",
            script_path=str(script_path),
        )

    assert job_id
    assert script_path.exists()


def test_slurm_config_and_config_helpers_warn_0_2_x():
    from runledger.ledger import get_cpu_config, get_gpu_config

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        cfg = SlurmConfig(cpu=2, memory=4096)
    assert cfg.cpu == 2 and cfg[1] == 4096  # 保持 NamedTuple 解包/索引语义
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        assert SlurmConfig.from_resource_spec(ResourceSpec()).to_resource_spec().cpu >= 1
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        assert get_cpu_config().partition == "partCPU"
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        assert get_gpu_config().gpu >= 1


def test_package_version_matches_loaded_source_even_with_stale_metadata(monkeypatch):
    """外部契约：源码版本号以加载的包代码为准，不因环境内残留旧安装 metadata 而谎报旧版本。"""
    import importlib.metadata as md
    import tomllib
    import runledger

    monkeypatch.setattr(md, "version", lambda name: "0.0.2" if name == "run-ledger" else "0")
    import runledger.service as svc_mod
    import runledger.cli as cli_mod

    pyproject_version = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    assert runledger.__version__ == pyproject_version
    assert svc_mod._package_version() == pyproject_version
    assert cli_mod._package_version() == pyproject_version

    import importlib.util
    if importlib.util.find_spec("mcp") is not None:
        import runledger.mcp.server as mcp_server_mod
        assert mcp_server_mod._package_version() == pyproject_version
        assert mcp_server_mod.SERVER_VERSION == pyproject_version


def test_ledger_get_or_create_attempt_warns(ledger, intent):
    intent_key = ledger.register_intent(intent)

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        attempt = ledger.get_or_create_attempt(
            intent_key, resource_spec=ResourceSpec()
        )

    assert attempt.attempt_id


def test_ledger_create_attempt_warns(ledger, intent):
    intent_key = ledger.register_intent(intent)
    fingerprint = ResourceSpec().fingerprint()

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        attempt = ledger.create_attempt(intent_key, fingerprint)

    assert attempt.attempt_id


def test_ledger_create_attempt_if_none_active_warns(ledger, intent):
    intent_key = ledger.register_intent(intent)
    fingerprint = ResourceSpec().fingerprint()

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        attempt, created = ledger.create_attempt_if_none_active(intent_key, fingerprint)

    assert created is True
    assert attempt.attempt_id


def test_digest_store_init_warns_and_roundtrip_works():
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        store = DigestStore()

    spec = {"script": "#!/bin/bash\necho ok\n"}
    digest = store.create(spec, cluster="test", action="submit")
    assert digest
    assert store.consume(digest, spec, cluster="test", action="submit") is True
    assert store.consume(digest, spec, cluster="test", action="submit") is False


def test_run_ledger_service_init_warns_without_ssh(backend):
    cluster_config = ClusterConfig("test", host="test.invalid", mode="ssh")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        service = RunLedgerService("test", cluster_config, backend=backend)

    matching = [
        item
        for item in caught
        if issubclass(item.category, DeprecationWarning)
        and "0.2.x" in str(item.message)
        and "RunLedgerService" in str(item.message)
    ]
    assert matching, f"未捕获到 RunLedgerService 的 0.2.x 废弃警告: {caught}"
    assert service.backend is backend
    assert service.cluster_name == "test"


class _FakeMCPServer:
    """仅实现 ``@server.tool(name=...)`` 注册接口的内存假服务器。"""

    def __init__(self):
        self.tools: dict = {}

    def tool(self, *args, **kwargs):
        tool_name = kwargs.get("name")

        def decorator(func):
            self.tools[tool_name or func.__name__] = func
            return func

        if args and callable(args[0]):
            return decorator(args[0])
        return decorator


def test_register_read_tools_warns_and_registers():
    server = _FakeMCPServer()

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        register_read_tools(server, lambda cluster: None)

    assert {"rl_list", "rl_status", "rl_show_intent", "rl_doctor"} <= set(server.tools)


def test_register_preview_tools_warns_and_registers():
    server = _FakeMCPServer()

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        register_preview_tools(server, lambda cluster: None)

    assert {"rl_preview_submit", "rl_preview_cancel"} <= set(server.tools)


def test_new_entrypoints_emit_no_deprecation_warnings(tmp_path):
    profile = ClusterConfig("test", host="test.invalid", mode="ssh")
    cfg = Config(clusters={"test": profile}, default_cluster="test")
    script = "#!/bin/bash\n#SBATCH --partition=partCPU\necho ok > out.txt\n"

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        svc = RunService(config=cfg, db_path=str(tmp_path / "svc.db"))
        preview = svc.preview_submit(
            cluster="test", job_script=script, workdir="/tmp/work"
        )
        plan = SubmissionPlan.from_script(
            script,
            cluster="test",
            workdir="/tmp/work",
            config=cfg,
            require_explicit_cluster=True,
        )

    deprecations = [
        item for item in caught if issubclass(item.category, DeprecationWarning)
    ]
    assert deprecations == []
    assert "approval_digest" in preview
    assert "plan" in preview
    assert plan.cluster == "test"


def test_legacy_submit_idempotent_under_deprecation(ledger, backend, intent):
    script_text = "#!/bin/bash\necho hi\n"
    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        first = ledger.submit(intent, ResourceSpec(), script_text)
    assert first.success
    sbatch_after_first = backend.sbatch_calls

    with pytest.warns(DeprecationWarning, match=r"0\.2\.x"):
        second = ledger.submit(intent, ResourceSpec(), script_text)

    assert second.attempt_id == first.attempt_id
    assert backend.sbatch_calls == sbatch_after_first == 1

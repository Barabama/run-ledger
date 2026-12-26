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


_GENERIC_PROFILE_ENV = "RUNLEDGER_CANARY_GENERIC_PROFILE"


@pytest.mark.canary(os.environ.get("RUNLEDGER_CANARY_GENERIC_PROFILE", "__unset_generic_profile__"))
def test_canary_v010_generic_profile(tmp_path, monkeypatch):
    """任意集群 profile 的通用 Canary 入口（不绑定任何特定服务器名）。

    外部用户用法（先在 ~/.runledger/credentials.toml 里配置自己的集群名 my-cluster）：
        $env:RUNLEDGER_CANARY_GENERIC_PROFILE = "my-cluster"   # bash: export RUNLEDGER_CANARY_GENERIC_PROFILE=my-cluster
        python -m pytest tests/test_canary_v010.py -k test_canary_v010_generic_profile \
            --canary --canary-target my-cluster -v

    双重门控不变：必须显式 --canary，且 --canary-target 与该环境变量值完全一致才会运行，
    否则严格 skip，绝不发起任何 SSH。
    """
    target = os.environ.get(_GENERIC_PROFILE_ENV, "").strip()
    if not target:
        pytest.skip(f"设置 {_GENERIC_PROFILE_ENV}=<profile> 后并配合同名 --canary-target 运行")
    _run_isolated_lifecycle(target, tmp_path, monkeypatch)

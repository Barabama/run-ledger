"""pytest 共享夹具（合并顶层 tests/ 与 runledger/tests/ 两套 conftest）。

文件内定义的夹具优先于本文件；例如 test_local_backend.py 自己定义 ``backend``
以注入 POSIX 命令垫片。
"""

from __future__ import annotations

import gc
import tempfile
import time
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _allow_deprecation_warnings():
    """0.1.0 起旧 Python 入口会发 0.2.x 废弃警告；默认不因警告报错，由测试显式断言。"""
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("default", DeprecationWarning)
        yield

from runledger.backends.fake_slurm import FakeSlurmBackend
from runledger.ledger import SlurmJobManagerLedger
from runledger.models import Intent


def pytest_addoption(parser):
    parser.addoption("--canary", action="store_true", help="Enable approved cluster tests")
    parser.addoption(
        "--canary-target", action="append", default=[], metavar="PROFILE",
        help="Confirm an approved cluster profile (repeat for multiple targets)",
    )


def _approved(config, marker):
    targets = config.getoption("canary_target")
    return config.getoption("canary") and bool(marker.args) and set(marker.args) <= set(targets)


def pytest_collection_modifyitems(config, items):
    for item in items:
        marker = item.get_closest_marker("canary") or item.get_closest_marker("integration")
        if marker and not _approved(config, marker):
            item.add_marker(pytest.mark.skip(reason="requires --canary and confirmed --canary-target"))


@pytest.fixture
def approved_canary(request):
    marker = request.node.get_closest_marker("canary")
    if not marker or not _approved(request.config, marker):
        pytest.skip("real cluster target not approved")


def _close_ledger(ledger: SlurmJobManagerLedger) -> None:
    """尽力关闭账本持有的 SQLite 连接（Windows 上否则临时目录无法删除）。"""
    for attr in ("_conn", "conn", "connection"):
        conn = getattr(ledger, attr, None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _rmtree_retry(path: str, attempts: int = 20, delay: float = 0.05) -> None:
    """Windows 上文件句柄释放有延迟，重试删除临时目录。"""
    import shutil

    for _ in range(attempts):
        try:
            shutil.rmtree(path)
            return
        except (PermissionError, OSError):
            gc.collect()
            time.sleep(delay)


@pytest.fixture
def temp_db():
    """临时 SQLite 数据库路径（所在目录在用例结束后删除）。"""
    tmpdir = tempfile.mkdtemp(prefix="runledger-test-")
    try:
        yield str(Path(tmpdir) / "test.db")
    finally:
        _rmtree_retry(tmpdir)


@pytest.fixture
def db_path(tmp_path):
    """隔离的 SQLite 数据库路径（每个用例一个全新账本）。"""
    return str(tmp_path / "ledger.db")


@pytest.fixture
def backend():
    """内存版 Slurm 后端，零延迟以避免测试变慢。"""
    return FakeSlurmBackend(latency_sec=0.01)


@pytest.fixture
def fake_backend():
    """确定性 Fake Slurm 后端：手动时钟，零提交延迟。"""
    return FakeSlurmBackend(latency_sec=0.0, deterministic=True)


@pytest.fixture
def ledger(temp_db, backend):
    """绑定临时数据库与 FakeSlurmBackend 的账本。"""
    obj = SlurmJobManagerLedger(temp_db, backend)
    try:
        yield obj
    finally:
        _close_ledger(obj)


@pytest.fixture
def make_intent():
    """构造合法 Intent 的工厂；可用关键字参数覆盖字段。"""

    def _make(
        command: str = "echo hello",
        workdir: str = "/home/user/project",
        **kwargs,
    ) -> Intent:
        return Intent(command=command, workdir=workdir, **kwargs)

    return _make


@pytest.fixture
def script_path(tmp_path):
    """一个看起来可执行的 Slurm 脚本路径。"""
    path = tmp_path / "job.sh"
    path.write_text("#!/bin/bash\necho hello\n", encoding="utf-8")
    return str(path)


@pytest.fixture(scope="session")
def repo_root() -> Path:
    """仓库根目录（pyproject.toml 所在处）。"""
    return Path(__file__).resolve().parent.parent

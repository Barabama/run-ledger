"""LocalBackend 测试。

分两层：

* **纯函数与探测逻辑**（解析、状态映射、token 匹配、job-id 校验、可用性
  与不支持客户端判定）：所有平台都跑；
* **子进程行为**（sbatch/squeue/scancel 的结局分类、超时、查询失败 ≠
  空队列、argv 保真）：用 POSIX 垫片驱动，**仅在 POSIX 上运行**（Windows
  跳过，因为本后端有意拒绝 ``.bat`` / ``.cmd`` 包装器）。在 Windows 上可
  通过 WSL 真实执行这一层::

      wsl python3 -m pytest tests/test_local_backend.py -q

  验证命令::

      pytest tests/test_local_backend.py -q          # Windows：纯函数层
      wsl python3 -m pytest tests/test_local_backend.py -q   # POSIX 子进程层

所有这些都只依赖 **垫片**，不接触真实 Slurm；真实集群行为仍需在真实 Slurm 集群
上用 ``SSHBackend`` 或本机 Slurm 验证。
"""

from __future__ import annotations

import os
import stat
import subprocess
import textwrap
import time
from pathlib import Path
from typing import Iterator

import pytest

from runledger.backends import local as local_mod
from runledger.backends.local import (
    LocalBackend,
    LocalSlurmError,
    SlurmCommandError,
    SlurmNotAvailableError,
    SlurmParseError,
    SlurmTimeoutError,
    UnsupportedClientError,
    _is_supported_client,
)
from runledger.errors import SbatchOutcomeUnknown, SbatchRejected
from runledger.models import AttemptState

IS_WINDOWS = os.name == "nt"
posix_only = pytest.mark.skipif(
    IS_WINDOWS, reason="posix shims only; run this test under WSL/Linux"
)


# ----------------------------------------------------------------------
# 垫片工具（POSIX）
# ----------------------------------------------------------------------

def write_shim(directory: Path, name: str, body: str) -> None:
    """在 ``directory`` 里写一个名为 ``name`` 的 POSIX 可执行垫片。"""
    path = directory / name
    path.write_text("#!/bin/sh\n" + textwrap.dedent(body).lstrip("\n"))
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def echo_shim(directory: Path, name: str, *lines: str) -> None:
    """写一个把 ``lines`` 逐行打印到 stdout 的垫片。"""
    body = "\n".join(f"printf '%s\\n' {_sh_quote(line)}" for line in lines)
    write_shim(directory, name, body + "\n")


def _sh_quote(text: str) -> str:
    return "'" + text.replace("'", "'\\''") + "'"


def _phony_shim(directory: Path, name: str) -> None:
    write_shim(directory, name, "exit 0\n")


@pytest.fixture()
def fake_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """把只含垫片的临时目录放到 PATH 最前面。"""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ["PATH"])
    yield bin_dir


@pytest.fixture()
def backend(fake_path: Path) -> LocalBackend:
    """四个工具都存在的 backend（默认 squeue 输出一个 RUNNING 作业）。"""
    echo_shim(fake_path, "sinfo", "slurm 23.11.4")
    echo_shim(fake_path, "sbatch", "12345;cluster")
    echo_shim(fake_path, "squeue", "12345|RUNNING|rl:tok-1")
    _phony_shim(fake_path, "scancel")
    b = LocalBackend()
    assert b.available
    return b


# ----------------------------------------------------------------------
# 纯函数：所有平台
# ----------------------------------------------------------------------

def test_detects_missing_slurm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.setenv("PATH", str(empty))
    b = LocalBackend()
    assert b.available is False
    assert set(b.missing_tools()) == {"sbatch", "squeue", "scancel", "sinfo"}
    with pytest.raises(SlurmNotAvailableError):
        b.squeue()
    with pytest.raises(SlurmNotAvailableError):
        b.reconcile_by_token("tok")
    assert b.scancel("1") is False
    # 进程从未启动 → 作业确定没有入队 → SbatchRejected（而非 unknown）。
    with pytest.raises(SbatchRejected):
        b.sbatch("job.sh")


@pytest.mark.skipif(not IS_WINDOWS, reason=".bat 包装器只存在于 Windows")
def test_bat_wrapper_is_unsupported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """.bat 客户端被判为不可用，且执行时抛 UnsupportedClientError。"""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("sinfo", "sbatch", "squeue", "scancel"):
        (bin_dir / f"{name}.bat").write_text("@echo off\r\nexit /b 0\r\n")
    monkeypatch.setenv("PATH", str(bin_dir))
    b = LocalBackend()
    assert b.available is False
    assert {"sbatch", "sinfo"} <= set(b.missing_tools())
    with pytest.raises(UnsupportedClientError):
        b.squeue()
    with pytest.raises(SbatchRejected):
        b.sbatch("job.sh")


class _ExplodingPopen:
    """一旦被构造就失败：证明进程从未启动。"""

    calls: list = []

    def __init__(self, *args, **kwargs):  # pragma: no cover - 不应被调用
        _ExplodingPopen.calls.append((args, kwargs))
        raise AssertionError("Popen 不应被调用")


# ----------------------------------------------------------------------
# 子进程行为：POSIX（垫片）
# ----------------------------------------------------------------------

@posix_only
def test_slurm_version(backend: LocalBackend) -> None:
    assert backend.slurm_version() == "slurm 23.11.4"


@posix_only
def test_sbatch_success_strips_cluster_suffix(backend: LocalBackend) -> None:
    assert backend.sbatch("job.sh", "tok-1") == "12345"


@posix_only
def test_sbatch_rejected_on_nonzero_exit(fake_path: Path) -> None:
    write_shim(fake_path, "sbatch", "echo 'invalid partition' >&2\nexit 1\n")
    b = LocalBackend()
    with pytest.raises(SbatchRejected) as info:
        b.sbatch("job.sh")
    assert info.value.returncode == 1
    assert "invalid partition" in str(info.value)


@posix_only
def test_sbatch_unparseable_output_is_outcome_unknown(fake_path: Path) -> None:
    echo_shim(fake_path, "sbatch", "not-a-job-id")
    with pytest.raises(SbatchOutcomeUnknown):
        LocalBackend().sbatch("job.sh")


@posix_only
def test_sbatch_blank_script_rejected_locally(backend: LocalBackend) -> None:
    with pytest.raises(SbatchRejected):
        backend.sbatch("")


@posix_only
def test_squeue_failure_raises_not_empty(fake_path: Path) -> None:
    write_shim(
        fake_path, "squeue",
        "echo 'unable to contact slurm controller' >&2\nexit 1\n",
    )
    with pytest.raises(SlurmCommandError) as info:
        LocalBackend().squeue()
    assert info.value.returncode == 1


@posix_only
def test_scancel_semantics(fake_path: Path) -> None:
    _phony_shim(fake_path, "scancel")
    assert LocalBackend().scancel("12345") is True

    write_shim(fake_path, "scancel", "exit 1\n")
    assert LocalBackend().scancel("12345") is False
    assert LocalBackend().scancel("") is False


@posix_only
@pytest.mark.parametrize("bad_id", ["-j", "--all", "123 456", "1;2", "abc"])
def test_scancel_rejects_option_like_ids(fake_path: Path, bad_id: str) -> None:
    # 垫片若被调用就会写一个 marker 文件；非法 id 必须根本不启动进程。
    marker = fake_path / "scancel-called"
    write_shim(fake_path, "scancel", f"touch {_sh_quote(str(marker))}\nexit 0\n")
    assert LocalBackend().scancel(bad_id) is False
    assert not marker.exists()


@posix_only
def test_reconcile_matrix(fake_path: Path) -> None:
    echo_shim(fake_path, "squeue", "12345|RUNNING|rl:tok-1")

    one = LocalBackend().reconcile_by_token("tok-1")
    assert one.matched == 1
    assert one.job_id == "12345"
    assert one.new_state is AttemptState.RUNNING

    zero = LocalBackend().reconcile_by_token("tok-missing")
    assert zero.matched == 0
    assert zero.new_state is AttemptState.SUBMISSION_UNKNOWN

    echo_shim(fake_path, "squeue", "1|RUNNING|rl:dup", "2|PENDING|rl:dup")
    many = LocalBackend().reconcile_by_token("dup")
    assert many.matched == 2
    assert many.job_ids == ["1", "2"]
    assert many.new_state is AttemptState.NEEDS_RECONCILE


@posix_only
def test_reconcile_query_failure_propagates(fake_path: Path) -> None:
    write_shim(fake_path, "squeue", "echo down >&2\nexit 1\n")
    with pytest.raises(LocalSlurmError):
        LocalBackend().reconcile_by_token("tok")


@posix_only
def test_squeue_by_token_ignores_prefix_matches(fake_path: Path) -> None:
    echo_shim(
        fake_path,
        "squeue",
        "1|RUNNING|rl:tok-1",
        "2|PENDING|rl:tok-12",
        "3|PENDING|rl:tok-1.other",
    )
    jobs = LocalBackend().squeue_by_token("tok-1")
    assert [j.job_id for j in jobs] == ["1"]


@posix_only
def test_timeout_kills_process_tree(fake_path: Path) -> None:
    # 挂起 30s；若不杀进程树，调用会阻塞数十秒。
    write_shim(fake_path, "squeue", "sleep 30\n")
    b = LocalBackend(timeout_sec=0.5)
    started = time.monotonic()
    with pytest.raises(SlurmTimeoutError):
        b.squeue()
    assert time.monotonic() - started < 10


@posix_only
def test_sbatch_timeout_is_outcome_unknown(fake_path: Path) -> None:
    write_shim(fake_path, "sbatch", "sleep 30\necho 1\n")
    b = LocalBackend(sbatch_timeout_sec=0.5)
    started = time.monotonic()
    with pytest.raises(SbatchOutcomeUnknown):
        b.sbatch("job.sh")
    assert time.monotonic() - started < 10


@pytest.mark.parametrize("script", ["-weird-name.sh", "--looks-like-option.sh"])
@posix_only
def test_sbatch_dash_script_is_not_an_option(fake_path: Path, script: str) -> None:
    """以 "-" 开头的脚本路径必须作为文件名传递，而不是被当作选项。"""
    out = fake_path / "argv.txt"
    write_shim(fake_path, "sbatch", f"printf '%s\\n' \"$@\" > \"{out}\"\necho 777\n")
    assert LocalBackend().sbatch(script) == "777"
    argv = out.read_text().splitlines()
    assert argv[-2:] == ["--", script]


# ----------------------------------------------------------------------
# argv 保真：验证垫片实际收到的参数与调用方意图一致
# ----------------------------------------------------------------------

@posix_only
def test_squeue_argv_is_preserved(fake_path: Path) -> None:
    """squeue 必须收到独立的 ``--format`` 与 ``%i|%T|%k``（不被管道分割）。"""
    out = fake_path / "squeue.argv"
    write_shim(
        fake_path,
        "squeue",
        f'for a in "$@"; do printf \'[%s]\\n\' "$a" >> "{out}"; done\n',
    )
    LocalBackend(user="tester").squeue()
    assert out.read_text().splitlines() == [
        "[--noheader]",
        "[--format]",
        "[%i|%T|%k]",
        "[--user=tester]",
    ]


@posix_only
def test_sbatch_argv_is_preserved(fake_path: Path) -> None:
    out = fake_path / "sbatch.argv"
    write_shim(
        fake_path,
        "sbatch",
        f'for a in "$@"; do printf \'[%s]\\n\' "$a" >> "{out}"; done\n',
    )
    with pytest.raises(SbatchOutcomeUnknown):
        LocalBackend().sbatch("my job.sh", "tok-1")
    assert out.read_text().splitlines() == [
        "[--parsable]",
        "[--comment]",
        "[rl:tok-1]",
        "[my job.sh]",
    ]


@posix_only
def test_percent_args_are_not_expanded(fake_path: Path) -> None:
    """``shell=False`` 下 ``%NAME%`` / ``%i|%T|%k`` 原样到达客户端。"""
    out = fake_path / "pct.argv"
    write_shim(
        fake_path,
        "sbatch",
        f'for a in "$@"; do printf \'[%s]\\n\' "$a" >> "{out}"; done\necho 5\n',
    )
    assert LocalBackend().sbatch("%TEMP%/job.sh", "%i|%T|%k") == "5"
    assert out.read_text().splitlines() == [
        "[--parsable]",
        "[--comment]",
        "[rl:%i|%T|%k]",
        "[%TEMP%/job.sh]",
    ]


@posix_only
@pytest.mark.parametrize("stdout", ["badline", "1|RUNNING", "1||x", " |RUNNING|x"])
def test_squeue_malformed_output_is_error(fake_path: Path, stdout: str) -> None:
    """受控 squeue 输出畸形 → SlurmParseError，而非“空队列”。"""
    echo_shim(fake_path, "squeue", stdout)
    with pytest.raises(SlurmParseError):
        LocalBackend().squeue()


@posix_only
@pytest.mark.parametrize(
    "state,expected",
    [
        ("PENDING", AttemptState.QUEUED),
        ("RUNNING", AttemptState.RUNNING),
        ("COMPLETED", AttemptState.COMPLETED_UNVALIDATED),
        ("FAILED", AttemptState.FAILED),
        ("TIMEOUT", AttemptState.TIMEOUT),
        ("NODE_FAIL", AttemptState.NODE_FAIL),
        ("CANCELLED", AttemptState.CANCELLED),
        ("WEIRD_UNKNOWN", AttemptState.RUNNING),
    ],
)
def test_reconcile_state_mapping(fake_path: Path, state: str, expected: AttemptState) -> None:
    """通过 squeue 输出触发 reconcile_by_token，验证可见的状态映射。"""
    echo_shim(fake_path, "squeue", f"1|{state}|rl:tok-1")
    result = LocalBackend().reconcile_by_token("tok-1")
    assert result.matched == 1
    assert result.new_state is expected

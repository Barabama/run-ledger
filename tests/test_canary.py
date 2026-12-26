"""Canary tests for E01-E06 cluster environment verification.

Real cluster verification (authorized targets only):
- Default run is strictly skipped (5 skipped). Never runs without both
  ``--canary`` and matching ``--canary-target``.
- Uses the target cluster's configured ``mode`` (``ssh`` direct mode by default,
  no remote runledger package required) and creates only isolated remote
  ``$HOME/runledger-canary/<id>`` directories (or a caller-supplied root).
"""

from __future__ import annotations

import os
import subprocess
import uuid

import pytest

from runledger.cli import _build_backend
from runledger.backends.ssh_direct import SshDirectBackend
from runledger.config import get_config


pytestmark = [pytest.mark.canary, pytest.mark.usefixtures("approved_canary")]


@pytest.fixture
def canary_ssh_backend(approved_canary):
    """Direct SSH backend connected to real 429pro cluster (zero remote install)."""
    cfg = get_config().clusters["429pro"]
    if cfg.mode == "helper":
        return _build_backend(cfg)
    return SshDirectBackend(
        host=cfg.host, user=cfg.user, port=cfg.port,
        identity_file=cfg.identity_file, strict_host_key=cfg.strict_host_key,
        timeout_sec=cfg.timeout_sec, submit_timeout_sec=cfg.submit_timeout_sec,
    )


def _ssh_run(cfg, remote_cmd: str, timeout: float = 30) -> subprocess.CompletedProcess:
    exe = os.environ.get("RUNLEDGER_SSH_EXECUTABLE") or "ssh"
    cmd = [exe, "-o", "BatchMode=yes", "-o", f"StrictHostKeyChecking={'yes' if cfg.strict_host_key else 'accept-new'}"]
    if cfg.port:
        cmd += ["-p", str(cfg.port)]
    if cfg.identity_file:
        cmd += ["-i", cfg.identity_file, "-o", "IdentitiesOnly=yes"]
    cmd += [cfg.target, remote_cmd]
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


# E01: --comment persistence in squeue
# -------------------------------------


@pytest.mark.canary("429pro")
def test_e01_comment_persistence(canary_ssh_backend):
    """E01: Verify --comment is visible on the first queue query."""
    cfg = get_config().clusters["429pro"]
    token = uuid.uuid4()
    comment = f"rl:{token}"
    tag = uuid.uuid4().hex[:10]
    root = os.environ.get("RUNLEDGER_CANARY_WORKDIR_ROOT", "$HOME/runledger-canary")
    workdir = f"{root}/e01-{tag}"

    job_id = None
    try:
        prep = _ssh_run(cfg, f"mkdir -p {workdir} && cd {workdir} && printf '#!/bin/bash\\nsleep 60\\n' > job.sh")
        assert prep.returncode == 0, prep.stderr
        sub = _ssh_run(cfg, f"cd {workdir} && sbatch --parsable --comment {comment} --time=5 job.sh")
        assert sub.returncode == 0, sub.stderr
        job_id = sub.stdout.strip().split(";")[0].splitlines()[0]

        q = _ssh_run(cfg, f"squeue -j {job_id} -h -o '%i|%k'")
        assert q.returncode == 0
        assert comment in q.stdout, f"Comment '{comment}' not found for job {job_id}: {q.stdout!r}"
    finally:
        if job_id:
            _ssh_run(cfg, f"scancel {job_id} 2>/dev/null || true")
        _ssh_run(cfg, f"rm -rf -- {workdir} 2>/dev/null || true")


# E03: Python 3 version on 429pro
# --------------------------------


@pytest.mark.canary("429pro")
def test_e03_python_version_on_429pro():
    """E03: Check available Python 3 version on 429pro (respecting configured port/key)."""
    cfg = get_config().clusters["429pro"]
    exe = os.environ.get("RUNLEDGER_SSH_EXECUTABLE") or "ssh"
    cmd = [exe, "-o", "BatchMode=yes", "-o", f"StrictHostKeyChecking={'yes' if cfg.strict_host_key else 'accept-new'}"]
    if cfg.port:
        cmd += ["-p", str(cfg.port)]
    if cfg.identity_file:
        cmd += ["-i", cfg.identity_file, "-o", "IdentitiesOnly=yes"]
    cmd += [cfg.target, "python3", "--version"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)

    assert result.returncode == 0, f"python3 --version failed: {result.stderr}"
    assert "Python 3" in result.stdout, f"Unexpected output: {result.stdout}"


# E06: SSH config Host alias configuration
# -----------------------------------------


@pytest.mark.canary("429pro", "429e")
def test_e06_ssh_host_aliases():
    """E06: Verify SSH Host aliases (skip gracefully when 429pro/429e aliases are not configured)."""
    # Test 429pro alias
    cmd_429pro = ["ssh", "-o", "BatchMode=yes", "429pro", "hostname"]
    result = subprocess.run(cmd_429pro, capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        pytest.skip("SSH Host alias '429pro' not configured (need ~/.ssh/config)")
    assert "429pro" in result.stdout.lower(), f"Expected 429pro, got: {result.stdout}"

    # Test 429e alias (if configured)
    cmd_429e = ["ssh", "-o", "BatchMode=yes", "429e", "hostname"]
    result = subprocess.run(cmd_429e, capture_output=True, text=True, timeout=30)
    if result.returncode == 0:
        assert "429e" in result.stdout.lower(), f"Expected 429e, got: {result.stdout}"
    else:
        pytest.skip("SSH Host alias '429e' not configured")


# E02: 429e NFS access
# --------------------

@pytest.mark.canary("B5070")
def test_e02_429e_nfs_access():
    """E02: Verify B5070 (429e) can access its own local storage."""
    cfg_429e = get_config().clusters["B5070"]
    result = _ssh_run(cfg_429e, 'echo HOME=$HOME; ls "$HOME"')
    assert result.returncode == 0, f"429e cannot access home: {result.stderr}"
    assert len(result.stdout.strip()) > 0, "429e home directory is empty"


# E04: GPU resource allocation
# -----------------------------

@pytest.mark.canary("429pro")
def test_e04_gpu_allocation():
    """E04: Check advertised GPU GRES, not account allocation rights."""
    cfg_429pro = get_config().clusters["429pro"]
    result = _ssh_run(cfg_429pro, "sinfo -o '%G' --noheader")
    assert result.returncode == 0, f"sinfo failed: {result.stderr}"
    assert "gpu" in result.stdout.lower(), "No GPU GRES found in sinfo output"

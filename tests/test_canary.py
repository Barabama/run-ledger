"""Canary tests for E01-E06 cluster environment verification.

These tests submit real jobs to 429pro and verify cluster behavior.
Execution requires --canary and explicit confirmation of every target profile.

Tests:
- test_e01_comment_persistence: E01 - comment persists in squeue (submits real job)
- test_e03_python_version_on_429pro: E03 - Python 3 version check (no job)
- test_e06_ssh_host_aliases: E06 - SSH aliases work (no job)
- test_e02_429e_nfs_access: E02 - 429e NFS access (no job)
- test_e04_gpu_allocation: E04 - GPU GRES available (no job)
"""

from __future__ import annotations

import subprocess
import uuid

import pytest

from runledger.cli import _build_backend
from runledger.config import get_config


pytestmark = [pytest.mark.canary, pytest.mark.usefixtures("approved_canary")]


@pytest.fixture
def canary_ssh_backend(approved_canary):
    """SSH backend connected to real 429pro cluster."""
    cfg = get_config().clusters["429pro"]
    return _build_backend(cfg)


# E01: --comment persistence in squeue
# -------------------------------------


@pytest.mark.canary("429pro")
def test_e01_comment_persistence(canary_ssh_backend):
    """E01: Verify --comment is visible on the first queue query."""
    token = uuid.uuid4()  # Use UUID directly, not str
    comment = f"rl:{token}"

    script = "#!/bin/bash\nsleep 120\n"

    # Submit with comment
    result = canary_ssh_backend.submit(script, token)
    assert result.success is True
    assert result.job_id is not None

    job_id = result.job_id

    try:
        # Immediately check squeue has the comment
        jobs = canary_ssh_backend.squeue_by_token(token)
        assert len(jobs) >= 1, f"No jobs found for token {token}"

        found = False
        for job in jobs:
            if job.comment and comment in job.comment:
                found = True
                break

        assert found, f"Comment '{comment}' not found in squeue output"

    finally:
        # Cleanup: cancel the job if it still exists
        try:
            canary_ssh_backend.scancel(job_id)
        except Exception:
            pass


# E03: Python 3 version on 429pro
# --------------------------------


@pytest.mark.canary("429pro")
def test_e03_python_version_on_429pro():
    """E03: Check available Python 3 version on 429pro."""
    cfg = get_config().clusters["429pro"]

    cmd = ["ssh", f"{cfg.user}@{cfg.host}", "python3", "--version"]

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert result.returncode == 0, f"python3 --version failed: {result.stderr}"
    assert "Python 3" in result.stdout, f"Unexpected output: {result.stdout}"


# E06: SSH config Host alias configuration
# -----------------------------------------


@pytest.mark.canary("429pro", "429e")
def test_e06_ssh_host_aliases():
    """E06: Verify SSH Host aliases for 429pro and 429e.

    This test requires SSH config file with Host aliases configured.
    On Windows, this typically means ~/.ssh/config with entries like:
        Host 429pro
            HostName 10.144.144.1
            User mcmf429
    """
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
    """E02: Check if 429e can access its local storage.

    Note: 429e (B5070) does not have access to 429pro's /nfs_hdd.
    This test verifies 429e can access its own storage.
    """
    cfg_429e = get_config().clusters["B5070"]

    # Test 429e can access its home directory using absolute path
    cmd = ["ssh", f"{cfg_429e.user}@{cfg_429e.host}", "bash", "-c", "ls $HOME"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)

    assert result.returncode == 0, f"429e cannot access home: {result.stderr}"
    assert len(result.stdout.strip()) > 0, "429e home directory is empty"


# E04: GPU resource allocation
# -----------------------------

@pytest.mark.canary("429pro")
def test_e04_gpu_allocation():
    """E04: Check advertised GPU GRES, not account allocation rights."""
    cfg_429pro = get_config().clusters["429pro"]

    # Query Slurm for GPU GRES
    cmd = ["ssh", f"{cfg_429pro.user}@{cfg_429pro.host}", "sinfo", "-o", "%G", "--noheader"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)

    assert result.returncode == 0, f"sinfo failed: {result.stderr}"
    assert "gpu" in result.stdout.lower(), "No GPU GRES found in sinfo output"

    # Note: Full GPU allocation test requires explicit GPU resource request
    # which should only be done with explicit user approval for each job.

"""MCP layer unit tests (M01-M08).

These tests exercise the real L0/L1 MCP tools through ``build_server()`` and
the real :class:`~runledger.mcp.service.RunLedgerService`, but inject a
``MagicMock`` in place of :class:`~runledger.backends.ssh.SSHBackend`.  No SSH
connection, helper process or Slurm job is involved: every cluster interaction
is a mocked backend method.

Tool calls go through ``MCPServer.call_tool(name, arguments)`` exactly as an
MCP client would invoke them, and the returned ``TextContent`` is decoded as
JSON.  Transport failures are asserted through the tool's normalized error
payload (``{"error": <code>, ...}``); the tests never inspect private tool
manager state.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from runledger.backends.ssh import SSHBackend, SSHConnectionError
from runledger.config import ClusterConfig
from runledger.mcp import server as server_module
from runledger.mcp.digest_store import DigestStore
from runledger.models import AttemptState, JobRecord

CLUSTER = "test"
DIGEST_RE = re.compile(r"^[0-9a-f]{32}$")

JOB_SCRIPT = "#!/bin/bash\n#SBATCH --job-name=rl-test\necho hello\n"


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------


def _call(server, name: str, arguments: dict) -> object:
    """Invoke an MCP tool and decode its JSON text payload."""
    result = asyncio.run(server.call_tool(name, arguments))
    assert result.is_error is False
    assert result.content, f"{name} returned no content"
    return json.loads(result.content[0].text)


@pytest.fixture
def mcp(tmp_path):
    """Build the MCP server over a mocked SSHBackend.

    Only the backend is faked: ``RunLedgerService._build_backend`` is patched
    to return the mock, so ``build_server()`` keeps ownership of service and
    digest-store lifetimes.  The configured ledger path is a nonexistent file
    under ``tmp_path`` so a stray write would be detectable.
    """
    backend = MagicMock(spec=SSHBackend)
    ledger_path = tmp_path / "ledger.db"
    cluster_config = ClusterConfig(
        name=CLUSTER, host="fake-host", ledger_path=str(ledger_path)
    )
    config = MagicMock()
    config.get_cluster.return_value = cluster_config
    service_cls = server_module.RunLedgerService

    with patch.object(server_module, "get_config", return_value=config), patch.object(
        service_cls, "_build_backend", staticmethod(lambda cfg: backend)
    ):
        server = server_module.build_server()
        yield SimpleNamespace(
            server=server,
            backend=backend,
            config=config,
            ledger_path=ledger_path,
        )


# ---------------------------------------------------------------------------
# M01 - rl_doctor ok when ping succeeds
# ---------------------------------------------------------------------------


def test_m01_rl_doctor_ok_when_ping_succeeds(mcp):
    # Use the real helper ping response shape (helper.py:799-800).
    mcp.backend._call_helper.return_value = {
        "success": True,
        "pong": True,
        "version": 1,
        "ledger_path": None,
        "error": None,
    }

    payload = _call(mcp.server, "rl_doctor", {"cluster": CLUSTER})

    assert payload["ok"] is True
    assert payload["cluster"] == CLUSTER
    assert payload.get("version") == 1
    assert payload.get("error") is None
    mcp.backend._call_helper.assert_called_once()
    request = mcp.backend._call_helper.call_args.args[0]
    assert request == {"action": "ping"}


# ---------------------------------------------------------------------------
# M02 - rl_doctor reports an error when SSH cannot connect
# ---------------------------------------------------------------------------


def test_m02_rl_doctor_error_on_ssh_connection_failure(mcp):
    mcp.backend._call_helper.side_effect = SSHConnectionError(
        "ssh: connect to host fake-host port 22: Connection refused"
    )

    payload = _call(mcp.server, "rl_doctor", {"cluster": CLUSTER})

    assert payload["ok"] is False
    assert payload["error"] == "ssh_connection_failed"
    assert payload["cluster"] == CLUSTER
    assert "message" in payload


# ---------------------------------------------------------------------------
# M03 - rl_list returns a JSON list of job dicts
# ---------------------------------------------------------------------------


def test_m03_rl_list_returns_json_job_list(mcp):
    mcp.backend.squeue.return_value = [
        JobRecord(
            job_id="101",
            slurm_state="RUNNING",
            comment="rl:11111111-1111-1111-1111-111111111111",
            start_time="2026-12-11T08:00:00",
        ),
        JobRecord(
            job_id="102",
            slurm_state="PENDING",
        ),
    ]

    payload = _call(mcp.server, "rl_list", {"cluster": CLUSTER, "limit": 10})

    assert isinstance(payload, list)
    assert [job["job_id"] for job in payload] == ["101", "102"]
    assert payload[0]["state"] == "RUNNING"
    # The attempt token is surfaced from the rl:<token> comment.
    assert payload[0]["attempt_token"] == "11111111-1111-1111-1111-111111111111"
    assert payload[1]["attempt_token"] is None
    mcp.backend.squeue.assert_called_once()


# ---------------------------------------------------------------------------
# M04 - rl_status known job vs unknown job
# ---------------------------------------------------------------------------


def test_m04_rl_status_known_and_unknown_job(mcp):
    known = {
        "job_id": "4242",
        "state": "RUNNING",
        "name": "known-job",
        "partition": "gpu",
        "comment": "rl:22222222-2222-2222-2222-222222222222",
        "start_time": "2026-12-11T08:05:00",
        "end_time": None,
    }
    mcp.backend.squeue_by_job_id.return_value = {"jobs": [known]}

    status = _call(mcp.server, "rl_status", {"cluster": CLUSTER, "job_id": "4242"})

    assert status["job_id"] == "4242"
    assert status["state"] == "RUNNING"
    assert "error" not in status
    mcp.backend.squeue_by_job_id.assert_called_once_with("4242")

    mcp.backend.squeue_by_job_id.return_value = {"jobs": []}
    missing = _call(mcp.server, "rl_status", {"cluster": CLUSTER, "job_id": "9999"})

    assert missing["error"] == "not_found"
    assert "state" not in missing


# ---------------------------------------------------------------------------
# M05 - rl_show_intent returns the attempt state
# ---------------------------------------------------------------------------


def test_m05_rl_show_intent_returns_attempt_state(mcp):
    attempt_id = "33333333-3333-3333-3333-333333333333"
    mcp.backend.get_attempt_state.return_value = AttemptState.RUNNING

    payload = _call(
        mcp.server, "rl_show_intent", {"cluster": CLUSTER, "attempt_id": attempt_id}
    )

    assert payload["attempt_id"] == attempt_id
    assert payload["state"] == "running"
    assert "error" not in payload
    mcp.backend.get_attempt_state.assert_called_once_with(attempt_id)


# ---------------------------------------------------------------------------
# M06 - rl_preview_submit: digest, no ledger write
# ---------------------------------------------------------------------------


def test_m06_rl_preview_submit_returns_digest_without_writes(mcp):
    payload = _call(
        mcp.server,
        "rl_preview_submit",
        {
            "cluster": CLUSTER,
            "job_script": JOB_SCRIPT,
            "resources_summary": "1 node, 8 cpus",
        },
    )

    preview = payload["preview"]
    digest = preview["digest"]
    assert preview["cluster"] == CLUSTER
    assert preview["job_script"] == JOB_SCRIPT
    assert isinstance(digest, str) and DIGEST_RE.match(digest), digest

    # Preview must be side-effect free: no submission, cancellation, ledger
    # write, or even a helper round-trip.
    mcp.backend.sbatch.assert_not_called()
    mcp.backend.scancel.assert_not_called()
    mcp.backend.submit.assert_not_called()
    mcp.backend._call_helper.assert_not_called()

    # A preview must not create or touch the cluster's ledger file.
    assert not mcp.ledger_path.exists()


# ---------------------------------------------------------------------------
# M07 - rl_preview_cancel: digest, no scancel
# ---------------------------------------------------------------------------


def test_m07_rl_preview_cancel_returns_digest_without_scancel(mcp):
    payload = _call(
        mcp.server, "rl_preview_cancel", {"cluster": CLUSTER, "job_id": "5150"}
    )

    preview = payload["preview"]
    assert preview["action"] == "cancel"
    assert preview["cluster"] == CLUSTER
    assert preview["job_id"] == "5150"
    assert DIGEST_RE.match(preview["digest"]), preview["digest"]

    mcp.backend.scancel.assert_not_called()
    mcp.backend.sbatch.assert_not_called()
    mcp.backend._call_helper.assert_not_called()
    assert not mcp.ledger_path.exists()


# ---------------------------------------------------------------------------
# M08 - repeated previews and digest-store TTL
# ---------------------------------------------------------------------------


def test_m08_preview_digests_and_digest_store_ttl(mcp):
    args = {
        "cluster": CLUSTER,
        "job_script": JOB_SCRIPT,
        "resources_summary": "1 node",
    }

    # TTL first: an entry created with a sub-millisecond TTL is treated as
    # absent once the clock advances, and consume() reports False.
    store = DigestStore()
    spec = {"action": "submit", "cluster": CLUSTER}
    expiring = store.create(spec, CLUSTER, "submit", ttl_sec=0.001)
    time.sleep(0.02)
    assert store.consume(expiring, spec, CLUSTER, "submit") is False

    # Sanity check that consume() is genuinely one-time for a live digest.
    live = store.create(spec, CLUSTER, "submit", ttl_sec=60)
    assert store.consume(live, spec, CLUSTER, "submit") is True
    assert store.consume(live, spec, CLUSTER, "submit") is False

    # Two previews of the same spec must each get their own digest entry.
    # ``DigestStore.create()`` mints a fresh random token per preview and
    # binds it to the canonical spec / cluster / action; re-previewing never
    # revives a token that was already consumed.
    first = _call(mcp.server, "rl_preview_submit", dict(args))
    second = _call(mcp.server, "rl_preview_submit", dict(args))

    digest_one = first["preview"]["digest"]
    digest_two = second["preview"]["digest"]
    assert DIGEST_RE.match(digest_one), digest_one
    assert DIGEST_RE.match(digest_two), digest_two
    assert digest_one != digest_two

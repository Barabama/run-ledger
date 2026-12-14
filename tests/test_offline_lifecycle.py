"""Exercise the real CLI, SSH JSON codec and helper without external processes."""

import json
import subprocess
import uuid

import pytest

from runledger import cli, helper
from runledger.config import ClusterConfig, Config


@pytest.mark.parametrize("outcome", ["accepted", "timeout", "response_lost", "write_failure", "switch_path"])
def test_replay_across_helper_requests(tmp_path, monkeypatch, capsys, outcome):
    profiles = {
        name: ClusterConfig(
            name, host=f"{name}.invalid",
            ledger_path=str(tmp_path / name / "helper_ledger.json"),
        )
        for name in ("other", "chosen")
    }
    config = Config(profiles, default_cluster="other")
    monkeypatch.setattr(cli, "get_config", lambda: config)
    token = str(uuid.uuid4())
    spec = tmp_path / "job.toml"
    spec.write_text(
        f'attempt_token = "{token}"\njob_script = "#!/bin/sh\\necho ok"\n'
        '[cluster]\nname = "chosen"\n', encoding="utf-8",
    )
    target = tmp_path / "chosen" / "helper_ledger.json"
    if outcome == "switch_path":
        profiles["chosen"].ledger_path = str(target.with_name("ledger.db"))
    submitted = []
    requests = []

    def scheduler(command, timeout):
        assert command[:4] == ["sbatch", "--parsable", "--comment", f"rl:{token}"]
        submitted.append(command)
        if outcome == "timeout":
            raise subprocess.TimeoutExpired(command, timeout)
        if outcome == "write_failure":
            def fail_write(path, data):
                raise OSError("disk full")

            monkeypatch.setattr(helper, "_write_ledger", fail_write)
        if outcome == "switch_path":
            target.with_name("ledger.db").unlink()
        return subprocess.CompletedProcess(command, 0, "42\n", "")

    def transport(command, **kwargs):
        assert command[-2] == "chosen.invalid"
        request = json.loads(kwargs["input"])
        assert request["ledger_path"] == profiles["chosen"].ledger_path
        requests.append(request)
        response = helper.handle_request(request)
        if outcome == "response_lost" and len(requests) == 1:
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        return subprocess.CompletedProcess(command, 0, json.dumps(response), "")

    monkeypatch.setattr(helper, "_run", scheduler)
    monkeypatch.setattr(subprocess, "run", transport)
    first = cli.main(["--cluster", "chosen", "submit", str(spec), "--yes"])
    assert first == (cli.EXIT_OK if outcome == "accepted" else cli.EXIT_NEEDS_RECONCILE)
    first_record = target.read_bytes() if target.exists() else None
    profiles["chosen"].ledger_path = str(target)
    second = cli.main(["submit", str(spec), "--yes"])
    unresolved = outcome in ("timeout", "write_failure", "switch_path")
    assert second == (cli.EXIT_NEEDS_RECONCILE if unresolved else cli.EXIT_OK)
    if outcome == "switch_path":
        assert not target.exists() and not target.with_name("ledger.db").exists()
    else:
        assert target.read_bytes() == first_record
        record = json.loads(first_record)["attempts"][token]
        expected = {"timeout": "SUBMISSION_UNKNOWN", "write_failure": "SUBMISSION_PENDING"}
        assert record["state"] == expected.get(outcome, "QUEUED")
        assert record["job_id"] == (None if unresolved else "42")
    assert capsys.readouterr().out.count(helper.attempt_id_for_token(token)) == 2
    assert len(requests) == 2
    assert len(submitted) == 1
    assert not (tmp_path / "other").exists()

"""RL-001: helper 只在临时目录使用模拟 sbatch。"""

import json
import sqlite3
import subprocess
import uuid
from contextlib import closing
from unittest.mock import Mock

import pytest

from runledger import helper


@pytest.fixture
def scheduler(monkeypatch):
    runner = Mock(return_value=subprocess.CompletedProcess(['sbatch'], 0, '42\n', ''))
    monkeypatch.setattr(helper, '_run', runner)
    return runner


def submit(path, token):
    return helper.handle_request({"action": "submit", "token": token, "script": "true"}, path)


def assert_blocked(path, scheduler):
    token = str(uuid.uuid4())
    result = submit(path, token)
    scheduler.assert_not_called()
    assert not result["success"] and result["error_kind"] == "rejected"
    assert result["state"] == "REJECTED" and "账本" in result["error"]
    state = helper.handle_request({"action": "state", "token": token}, path)
    assert not state["success"] and state.get("state") != "NOT_SUBMITTED"


@pytest.mark.parametrize("name", ["ledger.db", "helper_ledger.json"])
def test_sqlite_or_ambiguous_history(tmp_path, scheduler, name):
    legacy = tmp_path / "ledger.db"
    with closing(sqlite3.connect(legacy)) as database:
        database.execute("CREATE TABLE history (id INTEGER)")
    original = legacy.read_bytes()
    assert_blocked(tmp_path / name, scheduler)
    assert legacy.read_bytes() == original
    assert not (tmp_path / "helper_ledger.json").exists()


@pytest.mark.parametrize("original", [
    b'', b'\xff', b'{', b'[]', b'{}', b'{"attempts":{}}', b'{"version":1}',
    b'{"version":true,"attempts":{}}', b'{"version":99,"attempts":{}}',
    b'{"version":1,"attempts":[]}', b'{"version":1,"attempts":{"bad":null}}',
    b'{"version":1,"attempts":{"bad":{}},"attempts":{}}',
])
def test_invalid_ledger(tmp_path, scheduler, original):
    path = tmp_path / "helper_ledger.json"
    path.write_bytes(original)
    assert_blocked(path, scheduler)
    assert path.read_bytes() == original


@pytest.mark.parametrize("damage", [None, {}, {"token": "wrong"}, {"attempt_id": []},
                                    {"state": "INVALID"}, {"job_id": None}])
def test_invalid_unrelated_claim(tmp_path, scheduler, damage):
    path = tmp_path / "helper_ledger.json"
    token = str(uuid.uuid4())
    record = dict(token=token, attempt_id="prior", state="QUEUED", job_id="42")
    record = {**record, **damage} if damage else damage
    original = json.dumps({"version": 1, "attempts": {token: record}}).encode()
    path.write_bytes(original)
    assert_blocked(path, scheduler)
    assert path.read_bytes() == original


def test_legacy_json_preserves_claim_without_migration(tmp_path, scheduler):
    legacy = tmp_path / "ledger.db"
    path = tmp_path / "helper_ledger.json"
    token = str(uuid.uuid4())
    first = submit(legacy, token)
    original = legacy.read_bytes()
    for target in (legacy, path):
        replay = submit(target, token)
        assert replay["duplicate"] and replay["job_id"] == "42"
        assert replay["attempt_id"] == first["attempt_id"]
    assert legacy.read_bytes() == original and not path.exists()
    scheduler.assert_called_once()


def test_two_json_histories_are_ambiguous(tmp_path, scheduler):
    original = b'{"version":1,"attempts":{}}'
    paths = [tmp_path / name for name in ("ledger.db", "helper_ledger.json")]
    for path in paths:
        path.write_bytes(original)
    for path in paths:
        assert_blocked(path, scheduler)
        assert path.read_bytes() == original


def test_new_profile_does_not_append_to_legacy_history(tmp_path, scheduler):
    legacy = tmp_path / "ledger.db"
    original = b'{"version":1,"attempts":{}}'
    legacy.write_bytes(original)
    path = tmp_path / "helper_ledger.json"
    result = submit(path, str(uuid.uuid4()))
    assert not result["success"]
    scheduler.assert_not_called()
    assert legacy.read_bytes() == original
    assert not path.exists()


@pytest.mark.parametrize("source, target", [
    ("ledger.db", "helper_ledger.json"), ("helper_ledger.json", "ledger.db"),
])
def test_pending_marker_survives_profile_switch(tmp_path, scheduler, source, target):
    token = str(uuid.uuid4())
    marker = tmp_path / f"{source}.{token}.pending"
    marker.write_text(helper.attempt_id_for_token(token), encoding="utf-8")
    result = submit(tmp_path / target, token)
    scheduler.assert_not_called()
    assert result["state"] == "SUBMISSION_UNKNOWN"
    assert not (tmp_path / target).exists()


def test_marker_write_failure_leaves_no_claim(tmp_path, scheduler, monkeypatch):
    path = tmp_path / "helper_ledger.json"
    token = str(uuid.uuid4())
    monkeypatch.setattr(type(path), "write_text", Mock(side_effect=OSError("disk full")))
    result = submit(path, token)
    assert result["state"] == "REJECTED"
    assert not path.exists()
    scheduler.assert_not_called()


@pytest.mark.parametrize("attempt_id", [42, "  ", []])
def test_invalid_attempt_id_cannot_damage_history(tmp_path, scheduler, attempt_id):
    path = tmp_path / "helper_ledger.json"
    request = {"action": "submit", "script": "true", "token": str(uuid.uuid4()),
               "attempt_id": attempt_id}
    assert not helper.handle_request(request, path)["success"]
    assert not path.exists()
    scheduler.assert_not_called()


def test_read_error(tmp_path, scheduler, monkeypatch):
    path = tmp_path / "helper_ledger.json"
    original = b'{"version":1,"attempts":{}}'
    path.write_bytes(original)
    monkeypatch.setattr(helper, "open", Mock(side_effect=PermissionError()), raising=False)
    assert_blocked(path, scheduler)
    assert path.read_bytes() == original


def test_claim_write_failure(tmp_path, scheduler, monkeypatch):
    path = tmp_path / "helper_ledger.json"
    monkeypatch.setattr(helper.os, "replace", Mock(side_effect=OSError("disk full")))
    result = submit(path, str(uuid.uuid4()))
    assert result["error_kind"] == "rejected" and not path.exists()
    scheduler.assert_not_called()


@pytest.mark.parametrize("failure", ["write", "missing", "corrupt", "lost", "changed"])
def test_finalisation_failure(tmp_path, scheduler, monkeypatch, failure):
    path = tmp_path / "helper_ledger.json"
    token = str(uuid.uuid4())
    snapshots = []

    def interrupt(*args, **kwargs):
        ledger = json.loads(path.read_bytes())
        assert ledger["attempts"][token]["state"] == "SUBMISSION_PENDING"
        if failure == "write":
            monkeypatch.setattr(helper.os, "replace", Mock(side_effect=OSError("disk full")))
        elif failure == "missing":
            path.unlink()
        elif failure == "corrupt":
            path.write_bytes(b'{')
        else:
            if failure == "lost":
                ledger["attempts"].clear()
            else:
                ledger["attempts"][token]["attempt_id"] = "other"
            path.write_text(json.dumps(ledger), encoding="utf-8")
        snapshots.append(path.read_bytes() if path.exists() else None)
        return scheduler.return_value

    scheduler.side_effect = interrupt
    result = submit(path, token)
    assert not result["success"] and result["error_kind"] == "unknown"
    assert result["state"] == "SUBMISSION_UNKNOWN" and result["job_id"] == "42"
    assert "写回" in result["error"]
    assert (path.read_bytes() if path.exists() else None) == snapshots[0]
    replay = submit(path, token)
    assert replay["state"] == "SUBMISSION_UNKNOWN" and not replay["success"]
    scheduler.assert_called_once()

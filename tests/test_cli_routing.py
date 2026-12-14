import json
from unittest.mock import Mock

import pytest

from runledger import cli
from runledger.backends import ssh
from runledger.config import ClusterConfig, Config
from runledger.models import AttemptState, ReconciliationResult, SubmissionResult

TOKEN = "00000000-0000-4000-8000-000000000001"
PAYLOAD = f'job_script = "true"\nattempt_token = "{TOKEN}"\n'


@pytest.fixture
def routing(monkeypatch):
    config = Config({name: ClusterConfig(name, name + ".invalid") for name in ("one", "two")})
    monkeypatch.setattr(cli, "get_config", lambda: config)
    factory = Mock()
    monkeypatch.setattr(ssh, "SSHBackend", factory)
    factory.return_value.submit.return_value = SubmissionResult(True, TOKEN, "123", AttemptState.QUEUED)
    factory.return_value.scancel.return_value = True
    factory.return_value.reconcile.return_value = ReconciliationResult(1, "123", new_state=AttemptState.QUEUED)
    return config, factory


@pytest.fixture
def spec(tmp_path):
    path = tmp_path / "spec.toml"
    path.write_text(PAYLOAD, encoding="utf-8")
    return path


@pytest.mark.parametrize("before", [True, False])
def test_global_options(before):
    options = ["--cluster", "two", "--json"]
    command = ["status", "123"]
    args = cli.build_parser().parse_args(options + command if before else command + options)
    assert (args.cluster, args.json) == ("two", True)


def test_selected_profile_identity_maps_to_ssh_key(routing, monkeypatch):
    _, factory = routing
    cluster = ClusterConfig("two", "two.invalid", identity_file="key.pem")
    monkeypatch.setattr(cli, "get_config", lambda: Config({"two": cluster}, "two"))
    cli._build_backend(cluster)
    factory.assert_called_once_with(host="two.invalid", ssh_key="key.pem")


@pytest.mark.parametrize("command", ["submit", "cancel", "reconcile"])
@pytest.mark.parametrize("source", ["before", "after", "default"])
def test_write_target(routing, spec, command, source, capsys):
    config, factory = routing
    config.default_cluster = "two" if source == "default" else "one"
    argv = [command, str(spec), "--yes"] if command == "submit" else [command, "123"]
    if source == "before":
        argv = ["--cluster", "two"] + argv
    elif source == "after":
        argv += ["--cluster", "two"]
    assert cli.main(["--json", *argv]) == cli.EXIT_OK
    factory.assert_called_once_with(host="two.invalid")
    backend = factory.return_value
    if command == "submit":
        backend.submit.assert_called_once_with("true", TOKEN)
    elif command == "cancel":
        backend.scancel.assert_called_once_with("123")
    else:
        backend.reconcile.assert_called_once_with("123")
    assert json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("command", ["submit", "cancel", "reconcile"])
@pytest.mark.parametrize("options", [[], ["--cluster", "missing"], ["--cluster", " "]])
def test_invalid_write_target(routing, spec, command, options, capsys):
    config, factory = routing
    if options:
        config.default_cluster = "one"
    argv = [command, str(spec), "--yes"] if command == "submit" else [command, "123"]
    assert cli.main(options + argv) == cli.EXIT_USAGE
    assert capsys.readouterr().err
    factory.assert_not_called()


@pytest.mark.parametrize("position", [0, 1, 2])
def test_conflicting_flags(routing, position, capsys):
    argv = ["--cluster=one", "--cluster=two"]
    argv.insert(position, "cancel")
    assert cli.main(argv + ["123"]) == cli.EXIT_USAGE
    assert "--cluster" in capsys.readouterr().err
    routing[1].assert_not_called()


@pytest.mark.parametrize("target", ["default", "toml", "both"])
def test_preview_and_execution_agree(routing, spec, target, capsys):
    config, factory = routing
    config.default_cluster = "two" if target == "default" else "one"
    if target != "default":
        spec.write_text(PAYLOAD + '[cluster]\nname = "two"', encoding="utf-8")
    argv = ["submit", str(spec)]
    if target == "both":
        argv = ["--cluster=two", *argv, "--cluster=two"]
    assert cli.main(argv) == cli.EXIT_OK
    assert "two" in capsys.readouterr().out
    factory.assert_not_called()
    assert cli.main(argv + ["--yes"]) == cli.EXIT_OK
    factory.assert_called_once_with(host="two.invalid")
    factory.return_value.submit.assert_called_once_with("true", TOKEN)


@pytest.mark.parametrize("execute", [[], ["--yes"]])
@pytest.mark.parametrize("selection, options", [
    ('cluster.name = "two"', ["--cluster=one"]),
    ('cluster.name = "missing"', []),
    ('cluster.name = " "', []),
    ('cluster = "two"', []),
    ('cluster.name = 42', []),
    ('[cluster]', []),
    ('[broken', []),
    ('', ["--force"]),
    ('', ["--reason", "test"]),
    ('', ["--force", "--reason", "test"]),
])
def test_invalid_submission_never_builds_backend(routing, spec, selection, options, execute, capsys):
    config, factory = routing
    config.default_cluster = "one"
    spec.write_text(PAYLOAD + selection, encoding="utf-8")
    assert cli.main(["submit", str(spec), *options, *execute]) == cli.EXIT_USAGE
    assert capsys.readouterr().err
    factory.assert_not_called()


def test_preview_is_not_compilation(routing, spec, capsys):
    spec.write_text('cluster.name = "two"\nintent.command = "true"', encoding="utf-8")
    argv = ["--json", "submit", str(spec)]
    assert cli.main(argv) == cli.EXIT_OK
    assert json.loads(capsys.readouterr().out)["cluster"] == "two"
    assert cli.main(argv + ["--yes"]) == cli.EXIT_USAGE
    routing[1].assert_not_called()


def test_invalid_token_rejected_before_backend(routing, spec):
    spec.write_text(PAYLOAD.replace(TOKEN, "invalid"), encoding="utf-8")
    assert cli.main(["submit", str(spec), "--cluster=two", "--yes"]) == cli.EXIT_USAGE
    routing[1].assert_not_called()

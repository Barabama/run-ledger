"""Offline checks for the cluster and ledger selected by the client."""

from pathlib import PurePosixPath

import pytest

from runledger.config import ClusterConfig, Config, ConfigError


def test_new_profiles_use_helper_json_without_rewriting_existing_paths(tmp_path):
    # 默认无预置私有主机（不泄露/不绑定作者环境）
    assert Config.from_defaults().list_clusters() == []
    cfg = Config({"example-hpc": ClusterConfig("example-hpc", host="login.example.edu", ledger_path="~/.runledger/helper_ledger.json")})
    config_path = tmp_path / "credentials.toml"
    cfg.save(config_path)
    generated = Config.load(config_path)
    assert PurePosixPath(generated.get_cluster("example-hpc").ledger_path).name == "helper_ledger.json"

    original = '[clusters.old]\nhost = "offline"\nledger_path = "/data/ledger.db"\n'
    config_path.write_text(original, encoding="utf-8")
    existing = Config.load(config_path).get_cluster("old")
    assert existing.to_ssh_config()["ledger_path"] == "/data/ledger.db"
    assert config_path.read_text(encoding="utf-8") == original


def test_explicit_selection_never_uses_insertion_order():
    config = Config({name: ClusterConfig(name, name) for name in ("first", "second")})
    assert config.get_cluster().name == "first"
    with pytest.raises(ConfigError):
        config.get_cluster(require_explicit=True)
    config.default_cluster = "second"
    assert config.get_cluster(require_explicit=True).name == "second"
    assert config.get_cluster("first", require_explicit=True).name == "first"


@pytest.mark.parametrize("name", ["", " ", " second ", "unknown", 42, []])
def test_invalid_explicit_target_never_falls_back(name):
    config = Config({"second": ClusterConfig("second", "offline")}, default_cluster="second")
    with pytest.raises(ConfigError):
        config.get_cluster(name, require_explicit=True)

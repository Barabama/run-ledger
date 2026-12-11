"""
Run Ledger 集群配置管理

从 ``~/.runledger/credentials.yaml`` 加载集群配置，支持多集群切换。

配置文件格式
------------

.. code-block:: yaml

    default: 429pro
    clusters:
      429pro:
        host: 10.144.144.1
        user: mcmf429
        identity_file: ~/.ssh/id_rsa_429
        ledger_path: /nfs_hdd/2025/gaominliang/.runledger/ledger.db
        helper_command: python3 -m runledger.helper
        timeout_sec: 30
        submit_timeout_sec: 180
        sacct_available: false

      B5070:
        host: 10.144.144.11
        user: mcmf507
        identity_file: ~/.ssh/id_rsa_b5070
        ledger_path: /nfs_hdd/2025/gaominliang/.runledger/ledger.db
        helper_command: python3 -m runledger.helper
        timeout_sec: 30
        submit_timeout_sec: 180
        sacct_available: false
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

DEFAULT_CONFIG_DIR = Path(os.environ.get("RUNLEDGER_CONFIG_DIR", "~/.runledger"))
DEFAULT_CONFIG_FILE = DEFAULT_CONFIG_DIR / "credentials.yaml"

# 默认集群配置（当配置文件不存在时使用）
DEFAULT_CLUSTERS = {
    "429pro": {
        "host": "10.144.144.1",
        "user": None,
        "identity_file": None,
        "ledger_path": None,
        "helper_command": "python3 -m runledger.helper",
        "timeout_sec": 30,
        "submit_timeout_sec": 180,
        "sacct_available": False,
    },
    "B5070": {
        "host": "10.144.144.11",
        "user": None,
        "identity_file": None,
        "ledger_path": None,
        "helper_command": "python3 -m runledger.helper",
        "timeout_sec": 30,
        "submit_timeout_sec": 180,
        "sacct_available": False,
    },
}


class ConfigError(RuntimeError):
    """配置加载错误。"""


class ClusterConfig:
    """单个集群的配置。"""

    __slots__ = (
        "name",
        "host",
        "user",
        "port",
        "identity_file",
        "ledger_path",
        "helper_command",
        "timeout_sec",
        "submit_timeout_sec",
        "sacct_available",
    )

    def __init__(
        self,
        name: str,
        host: str,
        user: Optional[str] = None,
        port: Optional[int] = None,
        identity_file: Optional[str] = None,
        ledger_path: Optional[str] = None,
        helper_command: Optional[str] = None,
        timeout_sec: Optional[int] = None,
        submit_timeout_sec: Optional[int] = None,
        sacct_available: Optional[bool] = None,
    ):
        self.name = name
        self.host = host
        self.user = user
        self.port = port
        self.identity_file = identity_file
        self.ledger_path = ledger_path
        self.helper_command = helper_command
        self.timeout_sec = timeout_sec
        self.submit_timeout_sec = submit_timeout_sec
        self.sacct_available = sacct_available

    def to_ssh_config(self) -> Dict[str, Any]:
        """转换为 SSHBackend 可用的配置字典。"""
        cfg: Dict[str, Any] = {"host": self.host}
        if self.user:
            cfg["user"] = self.user
        if self.port:
            cfg["port"] = self.port
        if self.identity_file:
            cfg["identity_file"] = self.identity_file
        if self.ledger_path:
            cfg["ledger_path"] = self.ledger_path
        if self.helper_command:
            cfg["helper_command"] = self.helper_command
        if self.timeout_sec:
            cfg["timeout_sec"] = self.timeout_sec
        if self.submit_timeout_sec:
            cfg["submit_timeout_sec"] = self.submit_timeout_sec
        return cfg

    def to_dict(self) -> Dict[str, Any]:
        """返回字典表示。"""
        return {k: getattr(self, k) for k in self.__slots__}


class Config:
    """全局配置管理。"""

    __slots__ = ("clusters", "default_cluster", "_config_path")

    def __init__(
        self,
        clusters: Dict[str, ClusterConfig],
        default_cluster: Optional[str] = None,
        config_path: Optional[Path] = None,
    ):
        self.clusters = clusters
        self.default_cluster = default_cluster
        self._config_path = config_path

    @classmethod
    def load(cls, config_path: Optional[Path] = None) -> Config:
        """
        从 YAML 文件加载配置。

        Args:
            config_path: 配置文件路径。None 时使用 ``~/.runledger/credentials.yaml``。

        Returns:
            Config 实例。

        Raises:
            ConfigError: 配置文件不存在或格式错误。
        """
        if config_path is None:
            config_path = DEFAULT_CONFIG_FILE.expanduser()

        config_path = Path(config_path)

        if not config_path.exists():
            # 配置文件不存在，返回默认配置
            return cls.from_defaults()

        try:
            with open(config_path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
        except yaml.YAMLError as exc:
            raise ConfigError(f"配置文件格式错误: {exc}") from exc

        clusters = {}
        clusters_data = data.get("clusters", {})
        if not clusters_data:
            return cls.from_defaults()

        for name, cfg in clusters_data.items():
            clusters[name] = ClusterConfig(
                name=name,
                host=cfg.get("host"),
                user=cfg.get("user"),
                port=cfg.get("port"),
                identity_file=cfg.get("identity_file"),
                ledger_path=cfg.get("ledger_path"),
                helper_command=cfg.get("helper_command"),
                timeout_sec=cfg.get("timeout_sec"),
                submit_timeout_sec=cfg.get("submit_timeout_sec"),
                sacct_available=cfg.get("sacct_available"),
            )

        return cls(
            clusters=clusters,
            default_cluster=data.get("default"),
            config_path=config_path,
        )

    @classmethod
    def from_defaults(cls) -> Config:
        """使用默认配置创建 Config 实例。"""
        clusters = {}
        for name, cfg in DEFAULT_CLUSTERS.items():
            clusters[name] = ClusterConfig(
                name=name,
                host=cfg["host"],
                user=cfg.get("user"),
                identity_file=cfg.get("identity_file"),
                ledger_path=cfg.get("ledger_path"),
                helper_command=cfg.get("helper_command"),
                timeout_sec=cfg.get("timeout_sec"),
                submit_timeout_sec=cfg.get("submit_timeout_sec"),
                sacct_available=cfg.get("sacct_available"),
            )
        return cls(clusters=clusters, default_cluster=None)

    def get_cluster(self, name: Optional[str] = None) -> ClusterConfig:
        """
        获取指定集群的配置。

        Args:
            name: 集群名称。None 时返回默认集群。

        Returns:
            ClusterConfig 实例。

        Raises:
            ConfigError: 集群不存在。
        """
        if name is None:
            name = self.default_cluster

        if name is None:
            if self.clusters:
                name = next(iter(self.clusters))
            else:
                raise ConfigError("无可用集群配置")

        if name not in self.clusters:
            raise ConfigError(f"集群不存在: {name}")

        return self.clusters[name]

    def list_clusters(self) -> List[str]:
        """返回所有集群名称。"""
        return list(self.clusters.keys())

    def save(self, config_path: Optional[Path] = None) -> None:
        """
        保存配置到 YAML 文件。

        Args:
            config_path: 配置文件路径。None 时使用加载时的路径。
        """
        if config_path is None:
            config_path = self._config_path

        if config_path is None:
            raise ConfigError("配置路径未设置")

        config_path = Path(config_path)
        config_path.parent.mkdir(parents=True, exist_ok=True)

        data = {
            "clusters": {
                name: cfg.to_dict()
                for name, cfg in self.clusters.items()
            },
        }
        if self.default_cluster:
            data["default"] = self.default_cluster

        with open(config_path, "w", encoding="utf-8") as f:
            yaml.dump(data, f, default_flow_style=False, allow_unicode=True)

    def ensure_config_dir(self) -> Path:
        """确保配置目录存在，返回目录路径。"""
        config_dir = DEFAULT_CONFIG_DIR.expanduser()
        config_dir.mkdir(parents=True, exist_ok=True)
        return config_dir


def init_config() -> None:
    """初始化默认配置文件（如果不存在）。"""
    config_path = DEFAULT_CONFIG_FILE.expanduser()
    if config_path.exists():
        return

    config = Config.from_defaults()
    config.save(config_path)
    print(f"已创建默认配置: {config_path}")


# 模块级单例（延迟加载）
_config: Optional[Config] = None


def get_config() -> Config:
    """获取全局配置实例（单例）。"""
    global _config
    if _config is None:
        _config = Config.load()
    return _config


def set_config(config: Config) -> None:
    """设置全局配置实例。"""
    global _config
    _config = config

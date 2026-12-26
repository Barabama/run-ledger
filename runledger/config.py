"""Run Ledger 集群配置管理（stdlib-only）。

配置文件默认位于 ``~/.runledger/credentials.toml``，可通过环境变量
``RUNLEDGER_CONFIG_DIR``（指定目录）或 ``RUNLEDGER_CONFIG_FILE``（指定文件）
覆盖；环境变量在每次解析时动态读取，不做 import 时冻结。

集群执行位置（``mode``）：

* ``ssh``（默认）：客户端通过系统 ``ssh`` 直接调用远端 Slurm 命令，无需远端
  安装 runledger；账本保存在本机 SQLite。
* ``helper``：客户端通过 SSH 调用远端已部署的 ``runledger.helper``，远端
  helper 持有提交 token 账本；本机同时保存意图级账本用于跨入口幂等。
* ``local``：在当前机器直接执行本机 Slurm 命令（用于登录节点本地运行）。
"""

from __future__ import annotations

import os
import tomllib
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Optional


def _resolve_config_file() -> Path:
    explicit = os.environ.get("RUNLEDGER_CONFIG_FILE")
    if explicit and explicit.strip():
        return Path(explicit).expanduser()
    config_dir = os.environ.get("RUNLEDGER_CONFIG_DIR")
    if config_dir and config_dir.strip():
        return Path(config_dir).expanduser() / "credentials.toml"
    return Path.home() / ".runledger" / "credentials.toml"


DEFAULT_CONFIG_DIR = Path("~/.runledger")
DEFAULT_CONFIG_FILE = DEFAULT_CONFIG_DIR / "credentials.toml"

# 默认配置不预置任何私有主机：未提供配置文件时 clusters 为空，绝不向任何主机发起 SSH。
DEFAULT_CLUSTERS: Dict[str, Dict[str, Any]] = {}

# ``runledger config init`` 写入的注释模板：供用户按需取消注释并修改为自己的集群。
_CONFIG_TEMPLATE = """# RunLedger cluster configuration (credentials.toml)
# 说明：
# - 每个 [clusters.<name>] 定义一个集群，profile 名可任意取（如 my-hpc、scnet）。
# - 默认 mode = "ssh"：远端无需安装 runledger 包，首次使用自动缓存零依赖 agent 到 ~/.cache/runledger/。
# - workdir（远端工作目录）请放在跨节点共享存储（如 /home、/scratch、共享 NFS）下，不要放在节点本地 /tmp。
# - 私钥路径支持 "~" 展开；请勿把本文件提交到公开 git 仓库。

# 示例 1：通用 Slurm 集群（自定义别名，主机与用户名按实际情况填写）
# [clusters.my-hpc]
# host = "login.example.edu"
# user = "your_username"
# mode = "ssh"
# strict_host_key = true

# 示例 2：公开超算平台 scnet（国家超算互联网，需使用平台分配的账号与分区）
# [clusters.scnet]
# host = "cancon.hpccube.com"
# port = 65023
# user = "your_scnet_account"
# identity_file = "~/.ssh/id_rsa_scnet"
# mode = "ssh"
# strict_host_key = true

# 取消上面至少一个示例的注释并修改后，可设置默认集群（多集群时强烈建议设置）：
# default = "my-hpc"
"""

VALID_MODES = ("ssh", "helper", "local")
DEFAULT_APPROVAL_TTL_SEC = 86400.0

_KNOWN_CLUSTER_KEYS = {
    "name", "host", "user", "port", "identity_file", "ledger_path",
    "helper_command", "timeout_sec", "submit_timeout_sec", "sacct_available",
    "mode", "strict_host_key", "allowed_workdir_root", "approval_ttl_sec",
    "default_partition", "account",
}


class ConfigError(RuntimeError):
    """配置加载错误。"""


def _toml_value(val: Any) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    if isinstance(val, str):
        escaped = val.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    raise TypeError(f"Unsupported TOML value type: {type(val)!r}")


def _toml_key(key: str) -> str:
    import re

    if re.fullmatch(r"[A-Za-z0-9_-]+", key):
        return key
    return _toml_value(key)


def _write_toml_config(data: Dict[str, Any], f) -> None:
    default = data.get("default")
    if default is not None:
        f.write(f"default = {_toml_value(default)}\n")

    for cluster_name, cluster_cfg in data.get("clusters", {}).items():
        f.write(f"\n[clusters.{_toml_key(cluster_name)}]\n")
        for key, val in cluster_cfg.items():
            if val is None:
                continue
            f.write(f"{_toml_key(key)} = {_toml_value(val)}\n")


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
        "mode",
        "strict_host_key",
        "allowed_workdir_root",
        "approval_ttl_sec",
        "default_partition",
        "account",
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
        mode: str = "ssh",
        strict_host_key: bool = True,
        allowed_workdir_root: Optional[str] = None,
        approval_ttl_sec: Optional[float] = None,
        default_partition: Optional[str] = None,
        account: Optional[str] = None,
        **extra: Any,
    ):
        if "controlled" in extra:
            controlled = extra.pop("controlled")
            if not isinstance(controlled, bool):
                raise ConfigError("controlled 必须是布尔值")
            if controlled and mode == "ssh":
                mode = "helper"
        if extra:
            raise ConfigError(f"集群 {name} 含未知配置字段: {sorted(extra)}")
        if not isinstance(name, str) or not name.strip() or name != name.strip():
            raise ConfigError(f"集群名称无效: {name!r}")
        if not isinstance(host, str) or not host.strip() or host.startswith("-"):
            raise ConfigError(f"集群 {name} 的 host 无效: {host!r}")
        if mode not in VALID_MODES:
            raise ConfigError(f"集群 {name} 的 mode 必须是 {VALID_MODES} 之一，实际为 {mode!r}")
        if type(strict_host_key) is not bool:
            raise ConfigError("strict_host_key 必须是布尔值")
        if port is not None and (isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535)):
            raise ConfigError(f"集群 {name} 的 port 无效: {port!r}")
        for label, value in (
            ("user", user),
            ("identity_file", identity_file),
            ("ledger_path", ledger_path),
            ("helper_command", helper_command),
        ):
            if value is not None and not isinstance(value, str):
                raise ConfigError(f"集群 {name} 的 {label} 必须是字符串")
        if user is not None and (not user or user.startswith("-")):
            raise ConfigError(f"集群 {name} 的 user 无效: {user!r}")
        if timeout_sec is not None and (isinstance(timeout_sec, bool) or timeout_sec <= 0):
            raise ConfigError(f"集群 {name} 的 timeout_sec 必须为正数")
        if submit_timeout_sec is not None and (isinstance(submit_timeout_sec, bool) or submit_timeout_sec <= 0):
            raise ConfigError(f"集群 {name} 的 submit_timeout_sec 必须为正数")
        if allowed_workdir_root is not None:
            if not isinstance(allowed_workdir_root, str) or not PurePosixPath(allowed_workdir_root).is_absolute():
                raise ConfigError(f"集群 {name} 的 allowed_workdir_root 必须是远端绝对 POSIX 路径")
            root_value = str(PurePosixPath(allowed_workdir_root))
        else:
            root_value = None
        if approval_ttl_sec is not None and (isinstance(approval_ttl_sec, bool) or float(approval_ttl_sec) <= 0):
            raise ConfigError("approval_ttl_sec 必须为正数秒数")
        for label, value in (("default_partition", default_partition), ("account", account)):
            if value is not None and (not isinstance(value, str) or not value.strip() or value.strip() != value or value.startswith("-")):
                raise ConfigError(f"集群 {name} 的 {label} 无效: {value!r}")

        self.name = name
        self.host = host
        self.user = user
        self.port = port
        # 配置中的私钥路径支持 ~ 简写并统一展开为绝对路径，避免 subprocess 直接传给 ssh 时找不到 ~
        self.identity_file = os.path.normpath(os.path.expanduser(identity_file)) if identity_file else None
        self.ledger_path = ledger_path
        self.helper_command = helper_command or "python3 -m runledger.helper"
        self.timeout_sec = int(timeout_sec) if timeout_sec is not None else 30
        self.submit_timeout_sec = int(submit_timeout_sec) if submit_timeout_sec is not None else 180
        self.sacct_available = sacct_available
        self.mode = mode
        self.strict_host_key = strict_host_key
        self.allowed_workdir_root = root_value
        self.default_partition = default_partition or None
        self.account = account or None
        self.approval_ttl_sec = (
            float(approval_ttl_sec) if approval_ttl_sec is not None else DEFAULT_APPROVAL_TTL_SEC
        )

    @property
    def target(self) -> str:
        return f"{self.user}@{self.host}" if self.user else self.host

    def to_ssh_config(self) -> Dict[str, Any]:
        """转换为 :class:`SSHBackend` 可用的关键字参数。"""
        cfg: Dict[str, Any] = {"host": self.host, "strict_host_key": self.strict_host_key}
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
        return {k: getattr(self, k) for k in self.__slots__}


class Config:
    """集群配置集合。"""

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
        path = Path(config_path).expanduser() if config_path is not None else _resolve_config_file()
        if not path.exists():
            return cls.from_defaults(config_path=None)

        try:
            with open(path, "rb") as f:
                data = tomllib.load(f)
        except (tomllib.TOMLDecodeError, UnicodeDecodeError, OSError) as exc:
            raise ConfigError(f"配置文件格式错误 ({path}): {exc}") from exc
        if not isinstance(data, dict):
            raise ConfigError("配置文件根节点必须是 TOML 表")

        clusters_data = data.get("clusters")
        if not clusters_data or not isinstance(clusters_data, dict):
            raise ConfigError(f"配置文件 {path} 缺少非空 [clusters.<name>] 表")

        default_cluster = data.get("default")
        if default_cluster is not None:
            if not isinstance(default_cluster, str) or default_cluster not in clusters_data:
                raise ConfigError(f"配置 default 指向不存在的集群: {default_cluster!r}")

        clusters: Dict[str, ClusterConfig] = {}
        for name, cfg in clusters_data.items():
            if not isinstance(cfg, dict):
                raise ConfigError(f"[clusters.{name}] 必须是表")
            unknown = set(cfg) - _KNOWN_CLUSTER_KEYS
            if unknown:
                raise ConfigError(f"[clusters.{name}] 含未知配置字段: {sorted(unknown)}")
            kwargs = {k: v for k, v in cfg.items() if k != "name"}
            clusters[name] = ClusterConfig(name=name, **kwargs)

        return cls(clusters=clusters, default_cluster=default_cluster, config_path=path)

    @classmethod
    def from_defaults(cls, config_path: Optional[Path] = None) -> Config:
        clusters = {
            name: ClusterConfig(name=name, **cfg) for name, cfg in DEFAULT_CLUSTERS.items()
        }
        return cls(clusters=clusters, default_cluster=None, config_path=config_path)

    def get_cluster(
        self, name: Optional[str] = None, *, require_explicit: bool = False
    ) -> ClusterConfig:
        if name is None:
            name = self.default_cluster

        if name is None:
            if require_explicit:
                raise ConfigError("未明确指定集群，且配置未设置 default")
            if self.clusters:
                name = next(iter(self.clusters))
            else:
                raise ConfigError(
                    f"尚未配置任何集群。请创建配置文件 {_resolve_config_file()}，"
                    "添加 [clusters.<你的集群名>] host=... user=...（可运行 runledger config init 生成模板）"
                )

        if not isinstance(name, str) or not name.strip() or name != name.strip():
            raise ConfigError(f"集群名称无效: {name!r}")
        if name not in self.clusters:
            available = ", ".join(sorted(self.clusters)) or "（空）"
            raise ConfigError(
                f"集群不存在: {name}（当前已配置: {available}；配置文件: {_resolve_config_file()}）"
            )

        return self.clusters[name]

    def list_clusters(self) -> List[str]:
        return list(self.clusters.keys())

    def save(self, config_path: Optional[Path] = None) -> None:
        raw_target = config_path or self._config_path
        if raw_target is None:
            raise ConfigError("配置路径未设置")
        target = Path(raw_target).expanduser()

        target.parent.mkdir(parents=True, exist_ok=True)
        data: Dict[str, Any] = {
            "clusters": {name: cfg.to_dict() for name, cfg in self.clusters.items()},
        }
        if self.default_cluster:
            data["default"] = self.default_cluster

        with open(target, "w", encoding="utf-8") as f:
            _write_toml_config(data, f)

    def ensure_config_dir(self) -> Path:
        config_dir = _resolve_config_file().parent
        config_dir.mkdir(parents=True, exist_ok=True)
        return config_dir


def init_config() -> None:
    config_path = _resolve_config_file()
    if config_path.exists():
        return
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(_CONFIG_TEMPLATE, encoding="utf-8")
    print(f"已创建配置模板: {config_path}（请编辑 [clusters.<name>] 填写你的集群信息后取消注释）")


_config_override: Optional[Config] = None
_loaded_cache: Dict[str, Config] = {}


def get_config() -> Config:
    """获取当前生效的 :class:`Config`。

    未通过 :func:`set_config` 覆盖时，按当前环境变量解析配置文件路径；
    同一进程内同一路径缓存一次加载结果。
    """
    if _config_override is not None:
        return _config_override
    key = str(_resolve_config_file().resolve())
    cached = _loaded_cache.get(key)
    if cached is not None:
        return cached
    loaded = Config.load(Path(key))
    _loaded_cache[key] = loaded
    return loaded


def set_config(config: Optional[Config]) -> None:
    """设置进程级配置覆盖；传 ``None`` 清除覆盖恢复文件加载。"""
    global _config_override
    _config_override = config

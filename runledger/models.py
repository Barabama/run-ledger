"""
Run Ledger 核心数据模型 / Core data models.

This module is the single source of truth for the vocabulary used by the
ledger and by every Slurm backend:

* :class:`ResourceSpec` - what resources a job asks Slurm for.
* :class:`Artifact` / :class:`ArtifactValidationState` - expected outputs and
  how their acceptance check went.
* :class:`Intent` - *what* computation is being requested.  Its
  :meth:`Intent.intent_key` is the idempotency key of the whole system.
* :class:`Attempt` / :class:`AttemptState` - one concrete submission of an
  intent (job id, token, lifecycle state, timestamps).
* :class:`JobRecord` - a point-in-time snapshot of Slurm's view of a job.
* :class:`SubmissionResult` / :class:`ReconciliationResult` - results of the
  two operations that talk to the cluster.

Design invariants
-----------------
* ``intent_key`` is derived exclusively from the *logical computation*:
  ``command``, ``workdir`` and ``input_manifest``.  ``expected_artifacts``
  describe how a result is accepted, not what is computed: they are recorded
  per attempt and never enter the key.
  Resources, time limits, run ids, attempt numbers, timestamps and job ids
  never enter the key (v2 contract, see docs/planning/05-core-data-model.md).
* Two attempts of the same intent with different resources share an
  ``intent_key`` but differ in ``resource_fingerprint``.
* All timestamps are timezone-aware UTC.  Inputs may be ``datetime`` objects
  or ISO-8601 strings (the SSH helper speaks JSON, and Slurm prints
  ``N/A``); they are normalised on construction.
* Enum *values* are lower-case because they are persisted in SQLite.  Enum
  *names* are upper-case; ``AttemptState("SUBMISSION_UNKNOWN")`` is accepted
  so the SSH helper can speak in names.

The module depends only on the Python standard library (``tomllib``,
``sqlite3`` consumers, ``json``, ``uuid``, ``dataclasses``, ``hashlib``).
"""

from __future__ import annotations

import hashlib
import json
import os
import posixpath
import tomllib
import uuid
import warnings
from collections import namedtuple
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
from enum import Enum
from pathlib import PurePosixPath
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Union

__all__ = [
    "ArtifactValidationState",
    "AttemptState",
    "ResourceSpec",
    "Artifact",
    "Intent",
    "Attempt",
    "JobRecord",
    "SubmissionResult",
    "ReconciliationResult",
    "SlurmConfig",
]


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

# Values that Slurm / the SSH helper emit when a field is unknown.  They are
# normalised to ``None`` instead of exploding in ``datetime.fromisoformat``.
_NULL_SENTINELS = frozenset({"", "n/a", "na", "none", "null", "-"})


def _coerce_datetime(
    value: Any,
    field_name: str,
    *,
    lenient: bool = False,
) -> Optional[datetime]:
    """
    Normalise a timestamp to a timezone-aware UTC ``datetime``.

    Args:
        value: ``None``, a ``datetime`` (naive values are assumed UTC) or an
            ISO-8601 string.  The ``Z`` suffix is accepted (Python >= 3.11).
        field_name: Used in error messages.
        lenient: When ``True``, unrecognised strings become ``None`` instead
            of raising.  Used for timestamps Slurm may not have supplied yet
            (``JobRecord``, ``Attempt.submitted_at`` and later); ``Attempt``
            applies it only to ``created_at``, which the client always sets.

    Returns:
        A timezone-aware ``datetime`` or ``None``.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.lower() in _NULL_SENTINELS:
            return None
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            if lenient:
                return None
            raise ValueError(
                f"{field_name} 不是合法的 ISO-8601 时间戳: {value!r}"
            ) from None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    if lenient:
        return None
    raise TypeError(
        f"{field_name} 必须是 datetime、ISO-8601 字符串或 None，"
        f"实际为 {type(value).__name__}"
    )


def _coerce_uuid(value: Any, field_name: str) -> uuid.UUID:
    """Coerce ``str``/``UUID`` to ``uuid.UUID`` (raises ``ValueError``)."""
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str):
        try:
            return uuid.UUID(value.strip())
        except ValueError:
            raise ValueError(
                f"{field_name} 不是合法的 UUID: {value!r}"
            ) from None
    raise TypeError(
        f"{field_name} 必须是 UUID 或 UUID 字符串，"
        f"实际为 {type(value).__name__}"
    )


def _optional_uuid(value: Any, field_name: str) -> Optional[uuid.UUID]:
    """Like :func:`_coerce_uuid` but passes ``None`` through."""
    if value is None:
        return None
    return _coerce_uuid(value, field_name)


def _toml_key(key: str) -> str:
    """Render a TOML key, quoting it only when it is not a bare key."""
    if key and all(c.isalnum() or c in "_-" for c in key):
        return key
    return json.dumps(key, ensure_ascii=False)


def _toml_value(value: Any, key: str) -> str:
    """Render a scalar or flat list as a TOML value."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        # JSON strings are valid TOML basic strings for our purposes.
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        if any(isinstance(item, (dict, list, tuple)) for item in value):
            raise TypeError(f"TOML 不支持嵌套数组：{key}")
        return "[" + ", ".join(_toml_value(item, key) for item in value) + "]"
    raise TypeError(
        f"无法把 {key} 的值 {type(value).__name__} 序列化为 TOML"
    )


def _now_utc() -> datetime:
    """Timezone-aware UTC 'now' (never ``datetime.utcnow``)."""
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class ArtifactValidationState(Enum):
    """
    科学产物验收状态 / Acceptance state of an expected artifact.

    Values are lower-case because they are stored verbatim in SQLite.
    """

    UNCHECKED = "unchecked"  # 尚未检查 / not checked yet
    VALID = "valid"  # 通过验收 / acceptance check passed
    INVALID = "invalid"  # 验收失败 / acceptance check failed
    LOST = "lost"  # 文件已丢失 / job finished but the file vanished

    @classmethod
    def _missing_(cls, value: object) -> Optional["ArtifactValidationState"]:
        # Accept member names ("VALID") as well as values ("valid").
        if isinstance(value, str):
            text = value.strip()
            member = cls._member_map_.get(text.upper())
            if member is not None:
                return member
            member = cls._value2member_map_.get(text.lower())
            if member is not None:
                return member
        return None


class AttemptState(Enum):
    """
    提交尝试的生命周期状态 / Lifecycle state of one submission attempt.

    The states fall into four groups: submission hand-shake, Slurm execution,
    artifact validation, and failure/recovery.  Values stay lower-case for
    database compatibility; the SSH helper emits upper-case *names*, which
    :meth:`_missing_` accepts as well.
    """

    # --- Submission (client <-> sbatch) ---
    SUBMISSION_PENDING = "submission_pending"  # 已分配 token，尚未 sbatch
    SUBMISSION_UNKNOWN = "submission_unknown"  # sbatch 结果不确定
    REJECTED = "rejected"  # sbatch 明确拒绝
    NOT_SUBMITTED = "not_submitted"  # 主动放弃或本地错误

    # --- Slurm execution ---
    QUEUED = "queued"  # 在队列中
    RUNNING = "running"  # 正在执行
    SUCCEEDED = "succeeded"  # Slurm 报告成功（exit code 0）
    COMPLETED_UNVALIDATED = "completed_unvalidated"  # 已完成，尚未验收产物

    # --- Artifact validation ---
    ARTIFACT_INVALID = "artifact_invalid"  # 产物验收失败
    FINISHED_UNVERIFIED = "finished_unverified"  # 完成但无回执（超时、收集失败）

    # --- Failure / recovery ---
    FAILED = "failed"  # Slurm 报告失败（非零 exit code）
    TIMEOUT = "timeout"  # 超时
    NODE_FAIL = "node_fail"  # 节点故障
    CANCELLED = "cancelled"  # 被取消
    LOST = "lost"  # 从 Slurm 消失且无回执
    NEEDS_RECONCILE = "needs_reconcile"  # 对账发现多个匹配

    @classmethod
    def _missing_(cls, value: object) -> Optional["AttemptState"]:
        # The SSH helper sends member names ("SUBMISSION_UNKNOWN",
        # "COMPLETED_UNVALIDATED"); the ledger stores values
        # ("submission_unknown").  Accept both, case-insensitively.
        if isinstance(value, str):
            text = value.strip()
            member = cls._member_map_.get(text.upper())
            if member is not None:
                return member
            member = cls._value2member_map_.get(text.lower())
            if member is not None:
                return member
        return None


# ---------------------------------------------------------------------------
# ResourceSpec
# ---------------------------------------------------------------------------


@dataclass(eq=False)
class ResourceSpec:
    """
    Slurm 资源配置 / Resource request for one Slurm job.

    The declared fields cover the common case; any additional
    ``sbatch`` flag can be passed as a keyword argument and is carried in
    :attr:`extra_kwargs`.  Extras participate in :meth:`to_dict`,
    :meth:`fingerprint`, :meth:`to_sbatch_flags` and :meth:`to_toml`.

    The class is mutable but supplies ``__eq__``/``__hash__`` based on
    :meth:`to_dict` / :meth:`fingerprint` so specs can be compared and used
    as dict keys.

    Example::

        spec = ResourceSpec(cpu=4, memory_gb=16, time_limit_min=120,
                            partition="compute", job_name="demo-qe",
                            constraint="gpu40")
        spec.to_sbatch_flags()
        spec.to_toml()
    """

    cpu: int = 1
    memory_gb: float = 2.0
    gpu_count: int = 0
    time_limit_min: int = 60
    partition: str = ""
    nodelist: Optional[str] = None
    account: Optional[str] = None
    qos: Optional[str] = None
    job_name: Optional[str] = None
    gres: Optional[str] = None

    def __init__(
        self,
        cpu: int = 1,
        memory_gb: float = 2.0,
        gpu_count: int = 0,
        time_limit_min: int = 60,
        partition: str = "",
        nodelist: Optional[str] = None,
        account: Optional[str] = None,
        qos: Optional[str] = None,
        job_name: Optional[str] = None,
        gres: Optional[str] = None,
        gpu_type: Optional[str] = None,
        **extra_kwargs: Any,
    ) -> None:
        """
        Build a resource request.

        Args:
            cpu: 每个任务的 CPU 数 / CPUs per task.
            memory_gb: 内存（GiB）/ memory in GiB.  Stored as ``float`` so
                TOML round-trips are exact.
            gpu_count: GPU 数量；未显式给出 ``gres`` 时生成
                ``--gres=gpu:{n}``（或指定 ``gpu_type`` 时为 ``gpu:<type>:<n>``）。
            time_limit_min: 时间限制（分钟）。
            partition: Slurm 分区名；默认 ``""`` 表示不指定分区（使用集群自身默认分区），
                也可在集群 profile 中配置默认分区或显式传入。
            nodelist: 指定节点（逗号分隔；``None`` 表示任意节点）。
            account: 账户名。
            qos: QoS 名称。
            job_name: 作业名。
            gres: 自定义 GRES 字符串（如 ``gpu:v100:2``），优先于
                ``gpu_count``。
            gpu_type: 可选 GPU 型号（如 ``v100``、``a100``），不设默认型号。
            extra_kwargs: 其他 sbatch 参数，例如 ``constraint``、
                ``mail_type``；``True`` 渲染为裸开关 ``--constraint``。
        """
        self.cpu = int(cpu)
        self.memory_gb = float(memory_gb)
        self.gpu_count = int(gpu_count)
        self.time_limit_min = int(time_limit_min)
        # None 或空字符串均表示“不指定分区”，由 Slurm 使用集群默认分区（不硬编码私有分区名）
        self.partition = "" if partition is None else str(partition)
        self.nodelist = nodelist
        self.account = account
        self.qos = qos
        self.job_name = job_name
        self.gres = gres
        self.gpu_type = gpu_type
        # 不能与已声明字段重名（Python 已把同名参数绑定到形参上）
        self.extra_kwargs: Dict[str, Any] = dict(extra_kwargs)

    # -- serialisation ------------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        """
        Return a flat dictionary of *all* resource attributes.

        Extra keyword arguments are merged last, so they may shadow the
        declared fields (same behaviour as the pre-v2 implementation).
        ``None`` values are kept so the dictionary is a faithful snapshot
        used by :meth:`fingerprint`.
        """
        data: Dict[str, Any] = {
            "cpu": self.cpu,
            "memory_gb": self.memory_gb,
            "gpu_count": self.gpu_count,
            "time_limit_min": self.time_limit_min,
            "partition": self.partition,
            "nodelist": self.nodelist,
            "account": self.account,
            "qos": self.qos,
            "job_name": self.job_name,
            "gres": self.gres,
        }
        if self.gpu_type is not None:
            data["gpu_type"] = self.gpu_type
        data.update(self.extra_kwargs)
        return data

    def to_toml(self, table: Optional[str] = None) -> str:
        """
        Serialise the spec to a flat TOML document.

        ``None`` values are omitted (TOML has no null); they restore to their
        defaults on :meth:`from_toml`, so a round trip preserves both the
        fingerprint and the sbatch flags.

        Args:
            table: When given, emit a ``[table]`` header first, e.g.
                ``spec.to_toml("resources")`` produces a document that can be
                appended to a full ``submit_spec.toml``.

        Returns:
            TOML text ending with a newline.
        """
        lines: List[str] = []
        if table:
            lines.append(f"[{table}]")
        for name in (
            "cpu",
            "memory_gb",
            "gpu_count",
            "time_limit_min",
            "partition",
            "nodelist",
            "account",
            "qos",
            "job_name",
            "gres",
        ):
            value = getattr(self, name)
            if value is None:
                continue
            lines.append(f"{_toml_key(name)} = {_toml_value(value, name)}")
        if self.gpu_type is not None:
            lines.append(f"gpu_type = {_toml_value(self.gpu_type, 'gpu_type')}")
        for name in sorted(self.extra_kwargs):
            value = self.extra_kwargs[name]
            if value is None:
                continue
            lines.append(f"{_toml_key(name)} = {_toml_value(value, name)}")
        return "\n".join(lines) + "\n"

    @classmethod
    def from_toml(cls, source: Union[str, bytes, "os.PathLike[str]"]) -> "ResourceSpec":
        """
        Parse a :class:`ResourceSpec` from TOML text, bytes, or a file path.

        Two layouts are accepted:

        * a flat table (the natural output of :meth:`to_toml`);
        * a full ``submit_spec.toml`` document that nests the values under a
          ``[resources]`` table (see ``examples/submit_spec.toml``).  The
          aliases ``[resource]``, ``[spec]`` and ``[resource_spec]`` are also
          recognised.

        Keys that match declared fields become constructor arguments; every
        other key is forwarded as an extra sbatch argument.

        Raises:
            ValueError: If the document contains nested tables instead of a
                flat resource table, or a value cannot be converted.
            tomllib.TOMLDecodeError: If the text is not valid TOML.
        """
        if isinstance(source, bytes):
            text = source.decode("utf-8-sig")
        elif isinstance(source, str):
            text = source.lstrip("﻿")
        elif isinstance(source, os.PathLike):
            with open(source, "r", encoding="utf-8-sig") as handle:
                text = handle.read()
        else:
            raise TypeError(
                "from_toml 需要 TOML 字符串、bytes 或路径，"
                f"实际为 {type(source).__name__}"
            )

        document = tomllib.loads(text)

        table: Mapping[str, Any] = document
        for alias in ("resources", "resource", "spec", "resource_spec"):
            nested = document.get(alias)
            if isinstance(nested, dict) and alias in document:
                table = nested
                break

        declared = {f.name for f in fields(cls)}
        known: Dict[str, Any] = {}
        extra: Dict[str, Any] = {}
        for key, value in table.items():
            if isinstance(value, dict):
                raise ValueError(
                    f"资源配置项 {key!r} 是嵌套表；"
                    "请使用扁平表或 [resources] 表"
                )
            if key in declared:
                known[key] = value
            else:
                extra[key] = value

        return cls(**known, **extra)

    # -- sbatch rendering ---------------------------------------------------

    def to_sbatch_flags(self) -> List[str]:
        """
        Render the spec as a list of ``sbatch`` command-line flags.

        The output is stable and intentionally identical to the pre-v2
        implementation: ``--cpus-per-task``/``--mem`` (MB)/``--time``/
        ``--partition`` first, then the optional named flags, then GRES,
        then extras (``True`` becomes a bare flag such as ``--exclusive``).
        """
        flags: List[str] = [
            f"--cpus-per-task={self.cpu}",
            f"--mem={int(self.memory_gb * 1024)}",  # Slurm 使用 MB
            f"--time={self.time_limit_min}",
        ]
        if self.partition:
            flags.append(f"--partition={self.partition}")

        if self.nodelist:
            flags.append(f"--nodelist={self.nodelist}")
        if self.account:
            flags.append(f"--account={self.account}")
        if self.qos:
            flags.append(f"--qos={self.qos}")
        if self.job_name:
            flags.append(f"--job-name={self.job_name}")
        if self.gres:
            flags.append(f"--gres={self.gres}")
        elif self.gpu_count > 0:
            gpu_label = f"gpu:{self.gpu_type}" if self.gpu_type else "gpu"
            flags.append(f"--gres={gpu_label}:{self.gpu_count}")

        for key, value in self.extra_kwargs.items():
            flag = f"--{key.replace('_', '-')}"
            if isinstance(value, bool):
                if value:
                    flags.append(flag)
            else:
                flags.append(f"{flag}={value}")

        return flags

    # -- identity -----------------------------------------------------------

    def fingerprint(self) -> str:
        """
        Return a 16-hex-character SHA-256 fingerprint of this resource request.

        Two specs with the same rendered flags produce the same fingerprint;
        changing CPU/GPU/memory/time/partition/nodelist (or any extra flag)
        produces a different one.  This fingerprint never enters
        ``Intent.intent_key`` - resources do not change *what* is computed.
        """
        payload = json.dumps(self.to_dict(), sort_keys=True, default=str)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ResourceSpec):
            return NotImplemented
        return self.to_dict() == other.to_dict()

    def __hash__(self) -> int:
        return hash(self.fingerprint())

    def __repr__(self) -> str:
        return (
            f"ResourceSpec(cpu={self.cpu}, mem={self.memory_gb}G, "
            f"gpu={self.gpu_count}, time={self.time_limit_min}m, "
            f"partition={self.partition})"
        )


# ---------------------------------------------------------------------------
# Artifact
# ---------------------------------------------------------------------------


@dataclass
class Artifact:
    """
    预期输出文件及其验证规则 / One expected output of an intent.

    ``validation_state`` and ``validation_error`` are deliberately *not*
    constructor arguments: an artifact is born ``UNCHECKED`` and is mutated
    by the acceptance checker after the job finishes.  ``asdict(artifact)``
    is stored by the ledger, so keep the field set stable.

    Attributes:
        name: 产物标识符，例如 ``"pwscf_out"``。
        path_pattern: 相对工作目录的路径/通配模式，例如 ``"pwscf.out"``
            或 ``"out/**/OUTCAR"``。
        description: 人类可读说明；不参与 ``intent_key``。
        validation_state: 验收状态（默认 ``UNCHECKED``）。
        validation_error: 验收失败原因（默认 ``None``）。
    """

    name: str
    path_pattern: str
    description: str = ""
    validation_state: ArtifactValidationState = field(
        default=ArtifactValidationState.UNCHECKED, init=False
    )
    validation_error: Optional[str] = field(default=None, init=False)

    def __post_init__(self) -> None:
        """Validate the identity fields; they must be non-blank strings."""
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("Artifact name 和 path_pattern 不能为空")
        if (
            not isinstance(self.path_pattern, str)
            or not self.path_pattern.strip()
        ):
            raise ValueError("Artifact name 和 path_pattern 不能为空")
        if not isinstance(self.description, str):
            raise ValueError("Artifact description 必须是字符串")


# ---------------------------------------------------------------------------
# Intent
# ---------------------------------------------------------------------------


@dataclass
class Intent:
    """
    计算意图 / The logical computation requested by the caller.

    An intent is *what* to run, not *how much* of it or *when*.  Its
    :meth:`intent_key` therefore hashes only ``command``, ``workdir`` and
    ``input_manifest``.  Resource changes create a new attempt of the same
    intent; command/workdir/manifest changes create a new intent.
    ``expected_artifacts`` are acceptance criteria recorded per attempt.

    Attributes:
        command: Shell 命令（例如 ``"pw.x < pwscf.in > pwscf.out"``）。
        workdir: 远端绝对路径（POSIX 语义）。
        input_manifest: 输入文件相对路径 -> hash 字符串。
        expected_artifacts: 预期产物列表。
    """

    command: str
    workdir: str
    input_manifest: Dict[str, str] = field(default_factory=dict)
    expected_artifacts: List[Artifact] = field(default_factory=list)

    def __post_init__(self) -> None:
        """
        Validate and normalise the intent.

        * ``command`` and ``workdir`` must be non-blank.
        * ``workdir`` is judged with **remote POSIX semantics**
           (:class:`pathlib.PurePosixPath`) - ``/home/user/...`` is absolute on
          the cluster even when the client runs on Windows.
        * ``input_manifest`` must be a mapping; a ``None`` value becomes ``{}``.
        * Artifact dictionaries (e.g. loaded from TOML) are upgraded to
          :class:`Artifact` instances.
        """
        if not isinstance(self.command, str) or not self.command.strip():
            raise ValueError("command 不能为空")
        if not isinstance(self.workdir, str) or not self.workdir:
            raise ValueError("workdir 不能为空")

        # 工作目录属于远端 Slurm 集群，一律按 POSIX 语义判定
        # （Windows 控制端的 WindowsPath 会把 /home/... 误判为相对路径，因此统一用 PurePosixPath）
        if not PurePosixPath(self.workdir).is_absolute():
            raise ValueError(f"workdir 必须是绝对路径：{self.workdir}")
        self.workdir = posixpath.normpath(self.workdir)

        if self.input_manifest is None:
            self.input_manifest = {}
        if not isinstance(self.input_manifest, Mapping):
            raise ValueError("input_manifest 必须是 {路径: hash} 映射")
        self.input_manifest = dict(self.input_manifest)

        normalised: List[Artifact] = []
        for index, artifact in enumerate(self.expected_artifacts or []):
            if isinstance(artifact, Artifact):
                normalised.append(artifact)
            elif isinstance(artifact, Mapping):
                try:
                    normalised.append(Artifact(**artifact))
                except TypeError as exc:
                    raise ValueError(
                        f"expected_artifacts[{index}] 不是合法 Artifact: {exc}"
                    ) from None
            else:
                raise ValueError(
                    f"expected_artifacts[{index}] 必须是 Artifact，"
                    f"实际为 {type(artifact).__name__}"
                )
        self.expected_artifacts = normalised

    def validate(self) -> None:
        """
        Perform the deeper, explicitly-invoked consistency checks.

        Construction already rejects a blank command/workdir and a relative
        workdir.  ``validate()`` additionally checks the manifest entries and
        artifact identities.  It is *not* called automatically so that
        partially-built intents (for example during CLI parsing) remain
        constructible.

        Raises:
            ValueError: On the first invalid field encountered.
        """
        if not self.command.strip():
            raise ValueError("command 不能为空")
        if not PurePosixPath(self.workdir).is_absolute():
            raise ValueError(f"workdir 必须是绝对路径：{self.workdir}")

        for path, digest in self.input_manifest.items():
            if not isinstance(path, str) or not path.strip():
                raise ValueError("input_manifest 的路径必须是非空字符串")
            if not isinstance(digest, str) or not digest.strip():
                raise ValueError(
                    f"input_manifest[{path!r}] 的 hash 必须是非空字符串"
                )

        seen_names: set[str] = set()
        for artifact in self.expected_artifacts:
            if artifact.name in seen_names:
                raise ValueError(f"expected_artifacts 中名称重复：{artifact.name}")
            seen_names.add(artifact.name)
            if not artifact.name.strip() or not artifact.path_pattern.strip():
                raise ValueError("Artifact name 和 path_pattern 不能为空")

    def intent_key(self) -> str:
        """
        计算意图键 / Compute the idempotency fingerprint of this intent.

        v2 契约：``intent_key`` 只包含逻辑计算内容，不包含：

        * ``resources`` / ``time_limit``（资源不改变计算本质）
        * ``run_id``、``attempt``、timestamps（执行元数据）
        * ``job_id``、``labels``（Slurm 生成的标识）
        * ``expected_artifacts``（验收口径，按 attempt 记录；改动后重新验收，
          不重新提交）
        * ``description``（纯文档字段）

        Returns:
            SHA-256 的前 16 个十六进制字符。 相同逻辑内容必然得到相同键。
        """
        key_data = {
            "command": self.command,
            "workdir": self.workdir,
            "input_manifest": self.input_manifest,
        }
        json_str = json.dumps(key_data, sort_keys=True, default=str)
        return hashlib.sha256(json_str.encode("utf-8")).hexdigest()[:16]

    def __repr__(self) -> str:
        return (
            f"Intent(cmd={self.command[:40]}..., workdir={self.workdir}, "
            f"artifacts={len(self.expected_artifacts)})"
        )


# ---------------------------------------------------------------------------
# Attempt
# ---------------------------------------------------------------------------


@dataclass
class Attempt:
    """
    一次提交尝试 / One concrete submission of an intent.

    The ``attempt_token`` is the recovery anchor: it is written to SQLite
    *before* ``sbatch`` and embedded in the Slurm comment (``rl:<token>``),
    so an interrupted submission can be reconciled by searching Slurm for the
    token.  Timestamps are normalised to aware UTC datetimes; UUID fields
    accept strings because rows are loaded from SQLite and JSON.

    Attributes:
        attempt_id: 尝试的唯一 ID。
        attempt_number: 同一 intent 的第几次尝试（从 1 开始）。
        attempt_token: 写入 Slurm comment 的唯一 token。
        intent_key: 对应 Intent 的 fingerprint。
        job_id: Slurm Job ID（提交成功前为 ``None``）。
        state: 当前生命周期状态。
        created_at: 本地创建时间（分配 token 的时刻）。
        submitted_at: ``sbatch`` 返回时间。
        started_at: Slurm 作业开始时间。
        exited_at: 作业退出时间。
        exit_code: 进程退出码。
        reason: 失败原因或状态说明。
        resource_fingerprint: 本次尝试所用资源的 fingerprint。
    """

    attempt_id: uuid.UUID = field(default_factory=uuid.uuid4)
    attempt_number: int = 1
    attempt_token: uuid.UUID = field(default_factory=uuid.uuid4)
    intent_key: str = ""

    job_id: Optional[str] = None
    state: AttemptState = AttemptState.SUBMISSION_PENDING

    created_at: datetime = field(default_factory=_now_utc)
    submitted_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    exited_at: Optional[datetime] = None

    exit_code: Optional[int] = None
    reason: Optional[str] = None

    resource_fingerprint: str = ""

    def __post_init__(self) -> None:
        """Normalise identifiers, enum and timestamps (no deep validation)."""
        self.attempt_id = _coerce_uuid(self.attempt_id, "attempt_id")
        self.attempt_token = _coerce_uuid(self.attempt_token, "attempt_token")

        if isinstance(self.state, str):
            self.state = AttemptState(self.state)
        elif not isinstance(self.state, AttemptState):
            raise TypeError(
                f"state 必须是 AttemptState，实际为 "
                f"{type(self.state).__name__}"
            )

        self.created_at = _coerce_datetime(self.created_at, "created_at")
        self.submitted_at = _coerce_datetime(
            self.submitted_at, "submitted_at", lenient=True
        )
        self.started_at = _coerce_datetime(
            self.started_at, "started_at", lenient=True
        )
        self.exited_at = _coerce_datetime(
            self.exited_at, "exited_at", lenient=True
        )

    def validate(self) -> None:
        """
        Verify cross-field consistency of the attempt.

        The ledger calls this when loading or auditing records; it is *not*
        invoked automatically, because Slurm reconciliation can legitimately
        produce a ``QUEUED`` attempt whose job id has not been observed yet.

        Checks:

        * UUIDs, positive ``attempt_number``, non-empty ``intent_key``;
        * ``exit_code`` is ``int`` or ``None``;
        * timestamp ordering for the timestamps that are present
          (``created <= submitted <= started <= exited``);
        * ``REJECTED`` / ``NOT_SUBMITTED`` carry a reason;
        * ``SUCCEEDED`` with a known exit code has ``exit_code == 0``.

        Raises:
            ValueError: On the first violated invariant.
        """
        if not isinstance(self.attempt_id, uuid.UUID):
            raise ValueError("attempt_id 必须是 UUID")
        if not isinstance(self.attempt_token, uuid.UUID):
            raise ValueError("attempt_token 必须是 UUID")
        if (
            isinstance(self.attempt_number, bool)
            or not isinstance(self.attempt_number, int)
            or self.attempt_number < 1
        ):
            raise ValueError("attempt_number 必须是 >= 1 的整数")
        if not isinstance(self.state, AttemptState):
            raise ValueError("state 必须是 AttemptState")
        if not isinstance(self.intent_key, str) or not self.intent_key.strip():
            raise ValueError("intent_key 不能为空")
        if self.exit_code is not None and (
            isinstance(self.exit_code, bool)
            or not isinstance(self.exit_code, int)
        ):
            raise ValueError("exit_code 必须是整数或 None")
        if self.job_id is not None and (
            not isinstance(self.job_id, str) or not self.job_id.strip()
        ):
            raise ValueError("job_id 必须是非空字符串或 None")

        for name in ("created_at", "submitted_at", "started_at", "exited_at"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, datetime):
                raise ValueError(f"{name} 必须是 datetime 或 None")

        ordered = [
            ("created_at", self.created_at),
            ("submitted_at", self.submitted_at),
            ("started_at", self.started_at),
            ("exited_at", self.exited_at),
        ]
        present = [(name, value) for name, value in ordered if value is not None]
        for (prev_name, prev), (next_name, nxt) in zip(present, present[1:]):
            if nxt < prev:
                raise ValueError(
                    f"时间戳顺序不合法：{next_name} 早于 {prev_name}"
                )

        if self.state in (
            AttemptState.REJECTED,
            AttemptState.NOT_SUBMITTED,
        ) and not (self.reason and self.reason.strip()):
            raise ValueError(f"{self.state.name} 状态必须提供 reason")

        if (
            self.state is AttemptState.SUCCEEDED
            and self.exit_code is not None
            and self.exit_code != 0
        ):
            raise ValueError("SUCCEEDED 状态的 exit_code 必须为 0 或未知")

    def __repr__(self) -> str:
        return (
            f"Attempt(id={str(self.attempt_id)[:8]}, "
            f"num={self.attempt_number}, "
            f"job_id={self.job_id}, "
            f"state={self.state.value})"
        )


# ---------------------------------------------------------------------------
# JobRecord
# ---------------------------------------------------------------------------


@dataclass
class JobRecord:
    """
    Slurm Job 状态快照 / Point-in-time view of a job as reported by Slurm.

    ``slurm_state`` is kept raw (``PENDING``, ``RUNNING``, ``COMPLETED``,
    ``FAILED``, ``TIMEOUT``, ``NODE_FAIL``, ``CANCELLED``, ``OUT_OF_MEMORY``,
    ...); mapping to :class:`AttemptState` belongs to the backend.  Timestamp
    strings coming from the SSH helper may be ``"N/A"`` and are normalised to
    ``None``; an unparseable ``last_updated`` falls back to "now".
    """

    job_id: str
    slurm_state: str
    submit_time: Optional[datetime] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    exit_code: Optional[int] = None
    reason: Optional[str] = None  # Slurm 状态说明
    comment: Optional[str] = None  # Slurm comment（通常包含 rl:<token>）
    last_updated: datetime = field(default_factory=_now_utc)
    attempt_id: Optional[str] = None  # 关联的 Attempt（若已知）
    name: Optional[str] = None
    partition: Optional[str] = None
    user: Optional[str] = None
    nodes: Optional[str] = None

    def __post_init__(self) -> None:
        """Normalise ids and timestamps; tolerate Slurm's ``N/A``."""
        if self.job_id is None or not str(self.job_id).strip():
            raise ValueError("job_id 不能为空")
        self.job_id = str(self.job_id).strip()

        if self.slurm_state is None or not str(self.slurm_state).strip():
            raise ValueError("slurm_state 不能为空")
        self.slurm_state = str(self.slurm_state).strip()

        self.submit_time = _coerce_datetime(
            self.submit_time, "submit_time", lenient=True
        )
        self.start_time = _coerce_datetime(
            self.start_time, "start_time", lenient=True
        )
        self.end_time = _coerce_datetime(
            self.end_time, "end_time", lenient=True
        )

        parsed_last_updated = _coerce_datetime(
            self.last_updated, "last_updated", lenient=True
        )
        self.last_updated = parsed_last_updated or _now_utc()


# ---------------------------------------------------------------------------
# Operation results
# ---------------------------------------------------------------------------


@dataclass
class SubmissionResult:
    """
    提交操作结果 / Outcome of a ``sbatch`` request.

    ``attempt_id`` accepts a ``str`` because the ledger stores UUIDs as text
    and hands them back verbatim; it is normalised to :class:`uuid.UUID` so
    callers always get the rich type.
    """

    success: bool
    attempt_id: uuid.UUID
    job_id: Optional[str] = None
    state: AttemptState = AttemptState.SUBMISSION_UNKNOWN
    error_message: Optional[str] = None
    attempt_token: Optional[uuid.UUID] = None

    def __post_init__(self) -> None:
        """Coerce ``attempt_id``/``attempt_token``/``state`` inputs."""
        self.attempt_id = _coerce_uuid(self.attempt_id, "attempt_id")
        self.attempt_token = _optional_uuid(self.attempt_token, "attempt_token")
        if isinstance(self.state, str):
            self.state = AttemptState(self.state)
        elif not isinstance(self.state, AttemptState):
            raise TypeError(
                f"state 必须是 AttemptState，实际为 "
                f"{type(self.state).__name__}"
            )


@dataclass
class ReconciliationResult:
    """
    对账结果 / Outcome of matching an attempt token against Slurm.

    ``matched`` is the number of jobs carrying the attempt token:
    ``0`` (not found - cleaned up or never submitted), ``1`` (unique match)
    or ``>1`` (ambiguous, needs a human).  ``job_ids`` lists every match and
    is populated for the multi-match case as well as the unique one.
    """

    matched: int
    job_id: Optional[str] = None
    job_ids: List[str] = field(default_factory=list)
    new_state: Optional[AttemptState] = None
    message: str = ""

    def __post_init__(self) -> None:
        """Normalise ``new_state`` and tolerate ``job_ids=None``."""
        if isinstance(self.new_state, str):
            self.new_state = AttemptState(self.new_state)
        elif self.new_state is not None and not isinstance(
            self.new_state, AttemptState
        ):
            raise TypeError(
                f"new_state 必须是 AttemptState 或 None，实际为 "
                f"{type(self.new_state).__name__}"
            )
        if self.job_ids is None:
            self.job_ids = []


# ---------------------------------------------------------------------------
# ht-vasp compatibility shim
# ---------------------------------------------------------------------------


class SlurmConfig(namedtuple("SlurmConfigBase", "cpu memory gpu time partition nodelist")):
    """
    兼容 ht-vasp 旧 API 的资源配置 / Legacy resource tuple.

    ``memory`` is in **MB** here (the old ht-vasp convention), while
    :class:`ResourceSpec` uses GiB.  The conversion helpers bridge the two
    representations; keep the arithmetic exact (``memory_gb = memory / 1024``)
    because tests and downstream code assert it.

    兼容说明：保留 NamedTuple 元组语义（解包、索引、``_replace``、``_asdict``），
    自 v0.1.0 起发出 ``DeprecationWarning``，将在 0.2.x 废弃移除，请使用
    :class:`ResourceSpec`。
    """

    __slots__ = ()

    def __new__(
        cls,
        cpu: int = 1,
        memory: int = 2048,
        gpu: int = 0,
        time: int = 60,
        partition: str = "partCPU",
        nodelist: Optional[str] = None,
        *,
        _warn: bool = True,
    ) -> "SlurmConfig":
        if _warn:
            warnings.warn(
                "SlurmConfig 为兼容旧接口保留，将在 0.2.x 废弃移除；请改用 ResourceSpec（memory_gb 单位 GiB）",
                DeprecationWarning,
                stacklevel=2,
            )
        return super().__new__(cls, cpu, memory, gpu, time, partition, nodelist)

    def __reduce__(self):
        return (SlurmConfig, tuple(self))

    @classmethod
    def from_resource_spec(cls, spec: ResourceSpec) -> "SlurmConfig":
        """Build a legacy config from a :class:`ResourceSpec` (GiB -> MB, 带废弃警告)."""
        return cls(
            cpu=spec.cpu,
            memory=int(spec.memory_gb * 1024),
            gpu=spec.gpu_count,
            time=spec.time_limit_min,
            partition=spec.partition,
            nodelist=spec.nodelist,
        )

    def to_resource_spec(self) -> ResourceSpec:
        """Convert back to :class:`ResourceSpec` (MB -> GiB)."""
        return ResourceSpec(
            cpu=self.cpu,
            memory_gb=self.memory / 1024,
            gpu_count=self.gpu,
            time_limit_min=self.time,
            partition=self.partition,
            nodelist=self.nodelist,
        )

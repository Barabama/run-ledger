"""
SlurmJobManagerLedger: 分布式作业账本

架构：
- 429pro 上运行 runledger-helper（本模块）
- Windows 通过 SSH 调用 helper，传入/接收 JSON
- Helper 管理 SQLite 账本和 Slurm 交互
- 所有写操作在本地执行；读操作支持缓存

关键设计：
1. 事务性：attempt token 分配和 SQLite 提交先于 sbatch
2. 对账：MinJobAge 300s 不保证恢复；relies on comment + token 唯一性
3. 多 Agent 安全：单一 SQLite writer（429pro），fcntl 锁（POSIX）或 Windows ssh 串行化
4. 日志和回执：Slurm comment 用于 Job ID 查询；脚本内 receipt 文件用于执行证据
"""

import os
import re
import shlex
import sqlite3
import json
import logging
import tempfile
import time
import uuid
import contextlib
from pathlib import Path, PurePosixPath
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional
from dataclasses import asdict

from .models import (
    Artifact,
    ArtifactValidationState,
    Attempt,
    AttemptState,
    Intent,
    ReconciliationResult,
    ResourceSpec,
    SlurmConfig,
    SubmissionResult,
)
from .backends.local import LocalBackend
from .errors import SbatchRejected, SbatchOutcomeUnknown

try:  # POSIX 文件锁（429pro）
    import fcntl  # type: ignore
except ImportError:  # pragma: no cover - Windows
    fcntl = None

try:  # Windows 本机文件锁
    import msvcrt  # type: ignore
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None

logger = logging.getLogger(__name__)

_DEPRECATION_HINT = (
    "该入口为兼容旧版保留，将在 0.2.x 废弃移除；"
    "请改用 runledger.RunService / SubmissionPlan 或 CLI `runledger`。"
)


class _LazyLocalBackend:
    """延迟实例化 LocalBackend 的代理（避免纯账本操作产生 PATH 探测副作用）。"""

    def __init__(self) -> None:
        self._impl: Optional[LocalBackend] = None

    def _get(self) -> LocalBackend:
        if self._impl is None:
            self._impl = LocalBackend()
        return self._impl

    def __getattr__(self, name: str):
        return getattr(self._get(), name)


def _warn_deprecated(name: str) -> None:
    import warnings

    warnings.warn(f"{name} {_DEPRECATION_HINT}", DeprecationWarning, stacklevel=3)

# 429pro 上 $HOME=/nfs_hdd/2025/gaominliang，因此默认路径即
# /nfs_hdd/2025/gaominliang/.runledger/ledger.db（NFS 上）。
DEFAULT_DB_PATH = Path.home() / ".runledger" / "ledger.db"

_LOCK_POLL_INTERVAL = 0.05

# 仍在进行中的 attempt：幂等复用，force 也不能覆盖
_ACTIVE_STATES = frozenset({
    AttemptState.SUBMISSION_PENDING,
    AttemptState.SUBMISSION_UNKNOWN,
    AttemptState.QUEUED,
    AttemptState.RUNNING,
})

# 写 exited_at 的终止状态
_TERMINAL_STATES = frozenset({
    AttemptState.SUCCEEDED,
    AttemptState.COMPLETED_UNVALIDATED,
    AttemptState.ARTIFACT_INVALID,
    AttemptState.FINISHED_UNVERIFIED,
    AttemptState.FAILED,
    AttemptState.TIMEOUT,
    AttemptState.NODE_FAIL,
    AttemptState.CANCELLED,
    AttemptState.LOST,
    AttemptState.REJECTED,
    AttemptState.NOT_SUBMITTED,
})

# 明确没有进入 Slurm 的终态：无需 force 即可重试
_RETRY_WITHOUT_FORCE = frozenset({
    AttemptState.REJECTED,
    AttemptState.NOT_SUBMITTED,
})

_REUSABLE_STATES = frozenset({
    AttemptState.QUEUED, AttemptState.RUNNING, AttemptState.SUCCEEDED,
})

# 尝试自动发现的旧 ht-vasp JSON Ledger 位置（只读导入，不修改源文件）
_LEGACY_LEDGER_CANDIDATES = (
    "~/.htvasp/slurm_intent_ledger.json",
    "~/.htvasp/ledger.json",
    "~/.runledger/legacy_ledger.json",
)

# 旧 ht-vasp INTENT_STATES -> 新 AttemptState
_LEGACY_STATE_MAP = {
    "planned": AttemptState.NOT_SUBMITTED,
    "submitting": AttemptState.SUBMISSION_PENDING,
    "submitted": AttemptState.QUEUED,
    "active": AttemptState.RUNNING,
    "completed": AttemptState.SUCCEEDED,
    "failed": AttemptState.FAILED,
    "reconcile_required": AttemptState.NEEDS_RECONCILE,
}

_CONDA_ENV_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]*$")

_ATTEMPT_COLUMNS = (
    "attempt_id, attempt_number, attempt_token, job_id, state, "
    "created_at, submitted_at, started_at, exited_at, exit_code, reason, "
    "resource_fingerprint, intent_key"
)

_ARTIFACT_COLUMNS = (
    "name, path_pattern, description, validation_state, validation_error, "
    "created_at, updated_at"
)


def _utc_now_iso() -> str:
    """当前 UTC 时间的 ISO-8601 字符串。"""
    return datetime.now(timezone.utc).isoformat()


def _coerce_state(value: Any) -> AttemptState:
    """接受 AttemptState、成员名或成员值，返回 AttemptState。"""
    if isinstance(value, AttemptState):
        return value
    try:
        return AttemptState(value)
    except ValueError:
        raise ValueError(f"未知的 AttemptState: {value!r}") from None


def _parse_memory_gb(value: Any) -> float:
    """
    把旧 API 的 memory 表示解析为 GiB。

    旧 ht-vasp 的 ``SlurmConfig.memory`` 是字符串（``"96G"``）；兼容层也接受
    纯数字（按旧约定视为 MB）。支持 M/MB、G/GB/GiB、T/TB 后缀。
    """
    if value is None:
        return 2.0
    if isinstance(value, (int, float)):
        return float(value) / 1024.0
    text = str(value).strip().upper()
    normalised = text.replace("IB", "").replace("B", "").strip()
    try:
        if normalised.endswith("T"):
            return float(normalised[:-1]) * 1024.0
        if normalised.endswith("G"):
            return float(normalised[:-1])
        if normalised.endswith("M"):
            return float(normalised[:-1]) / 1024.0
        return float(normalised) / 1024.0
    except ValueError:
        raise ValueError(f"无法解析 memory: {value!r}") from None


def _parse_time_limit_minutes(value: Any) -> int:
    """把旧 API 的 time/time_limit 表示解析为分钟。"""
    if value is None:
        return 60
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return 60
    if text.isdigit():
        return int(text)
    days = 0
    if "-" in text:
        day_part, text = text.split("-", 1)
        days = int(day_part)
    parts = [int(part) for part in text.split(":")]
    if len(parts) == 3:
        hours, minutes, _seconds = parts
    elif len(parts) == 2:
        hours, minutes = parts
    elif len(parts) == 1:
        hours, minutes = 0, parts[0]
    else:
        raise ValueError(f"无法解析 time_limit: {value!r}")
    return days * 1440 + hours * 60 + minutes


def _map_legacy_state(raw: Any) -> AttemptState:
    """旧 ht-vasp intent state -> AttemptState（无法识别时保守记为未知）。"""
    if isinstance(raw, AttemptState):
        return raw
    if raw is None:
        return AttemptState.SUBMISSION_UNKNOWN
    text = str(raw).strip()
    mapped = _LEGACY_STATE_MAP.get(text.lower())
    if mapped is not None:
        return mapped
    try:
        return AttemptState(text)
    except ValueError:
        logger.warning("无法识别的旧 ledger 状态 %r，按 submission_unknown 处理", raw)
        return AttemptState.SUBMISSION_UNKNOWN


def _acquire_fd_lock(fd: int, timeout: float) -> None:
    """在已打开的锁文件描述符上获取排他锁（阻塞直到 timeout）。"""
    deadline = time.monotonic() + timeout
    while True:
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            if msvcrt is not None:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return
            # 未知平台：无文件锁可用，退回 SQLite 自身的串行化
            return
        except OSError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"获取账本文件锁超时（{timeout}s）") from None
            time.sleep(_LOCK_POLL_INTERVAL)


def _release_fd_lock(fd: int) -> None:
    """释放 :func:`_acquire_fd_lock` 获取的锁。"""
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        elif msvcrt is not None:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    except OSError:  # pragma: no cover - 释放失败不应影响事务结果
        logger.debug("释放文件锁失败", exc_info=True)


@contextlib.contextmanager
def _get_db_connection(db_path, lock_timeout: float = 30.0, immediate: bool = False):
    """
    SQLite 连接管理器：文件锁 + 事务边界 + 确保关闭。

    429pro 上账本位于 NFS，SQLite 的字节范围锁在 NFS 上并不可靠，
    因此另开一个 sidecar ``<db>.lock`` 文件，用 ``fcntl.flock``（POSIX）
    或 ``msvcrt.locking``（Windows）做进程间排他。``BEGIN IMMEDIATE``
    保证写事务开始即拿 SQLite 写锁，避免升级死锁。
    """
    db_path = Path(db_path)
    lock_path = db_path.with_name(db_path.name + ".lock")
    lock_fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        _acquire_fd_lock(lock_fd, lock_timeout)
        conn = sqlite3.connect(str(db_path), timeout=lock_timeout)
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = %d" % int(lock_timeout * 1000))
        # 启用 WAL 模式提高并发性
        db_text = str(db_path)
        is_network_like = db_text.startswith(("/nfs", "/mnt", "//", "\\\\")) or "journal_mode=delete" in os.environ.get("RUNLEDGER_SQLITE_OPTIONS", "")
        conn.execute("PRAGMA journal_mode = DELETE" if is_network_like else "PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        try:
            if immediate:
                conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    finally:
        _release_fd_lock(lock_fd)
        os.close(lock_fd)


class SlurmJobManagerLedger:
    """
    Slurm 作业账本

    管理 Attempt 记录、Job 状态、Artifact 验收。
    """

    def __init__(self, db_path: str = None, backend: LocalBackend = None,
                 legacy_ledger_path: str = None, auto_import_legacy: bool = False):
        """
        初始化账本

        Args:
            db_path: SQLite 数据库文件路径；None 时用
                ``~/.runledger/ledger.db``（429pro 上即
                ``/nfs_hdd/2025/gaominliang/.runledger/ledger.db``）
            backend: Slurm 后端（默认创建 LocalBackend）
            legacy_ledger_path: 显式指定要导入的旧 ht-vasp JSON Ledger 路径
            auto_import_legacy: 是否扫描默认位置导入旧账本（默认 False；0.1.0 起不再隐式写库）
        """
        self.db_path = Path(db_path) if db_path is not None else DEFAULT_DB_PATH
        # 不在账本构造时实例化 LocalBackend（避免纯 DB 读写触发 Slurm PATH 探测与告警）
        self.backend = backend if backend is not None else _LazyLocalBackend()
        self._init_db()
        if legacy_ledger_path is not None or auto_import_legacy:
            self._load_legacy_ledger_if_present(legacy_ledger_path)

    def _init_db(self):
        """初始化数据库架构"""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        with _get_db_connection(self.db_path, immediate=True) as conn:
            conn.execute("PRAGMA foreign_keys = ON")

            # 存储意图（用于重复检测）
            conn.execute("""
                CREATE TABLE IF NOT EXISTS intents (
                    intent_key TEXT PRIMARY KEY,
                    command TEXT NOT NULL,
                    workdir TEXT NOT NULL,
                    input_manifest TEXT,  -- JSON
                    expected_artifacts TEXT,  -- JSON
                    created_at TEXT NOT NULL
                )
            """)

            # 存储提交尝试
            conn.execute("""
                CREATE TABLE IF NOT EXISTS attempts (
                    attempt_id TEXT PRIMARY KEY,
                    attempt_number INTEGER NOT NULL,
                    attempt_token TEXT UNIQUE NOT NULL,
                    intent_key TEXT NOT NULL,

                    job_id TEXT,
                    state TEXT NOT NULL,

                    created_at TEXT NOT NULL,
                    submitted_at TEXT,
                    started_at TEXT,
                    exited_at TEXT,

                    exit_code INTEGER,
                    reason TEXT,
                    resource_fingerprint TEXT NOT NULL,

                    FOREIGN KEY (intent_key) REFERENCES intents(intent_key),
                    UNIQUE (intent_key, attempt_number)
                )
            """)

            # Slurm 作业状态缓存
            conn.execute("""
                CREATE TABLE IF NOT EXISTS job_records (
                    job_id TEXT PRIMARY KEY,
                    slurm_state TEXT NOT NULL,
                    submit_time TEXT,
                    start_time TEXT,
                    end_time TEXT,
                    exit_code INTEGER,
                    reason TEXT,
                    comment TEXT,
                    last_updated TEXT NOT NULL,
                    attempt_id TEXT
                )
            """)

            # 老库可能没有 attempt_id 列，补齐（SQLite 无法加 FK，语义上仍可用）
            existing_columns = {
                row[1] for row in conn.execute("PRAGMA table_info(job_records)")
            }
            if "attempt_id" not in existing_columns:
                conn.execute("ALTER TABLE job_records ADD COLUMN attempt_id TEXT")

            attempt_cols = {
                row[1] for row in conn.execute("PRAGMA table_info(attempts)")
            }
            if "script_sha256" not in attempt_cols:
                conn.execute("ALTER TABLE attempts ADD COLUMN script_sha256 TEXT")
            if "script_text" not in attempt_cols:
                conn.execute("ALTER TABLE attempts ADD COLUMN script_text TEXT")
            if "slurm_state" not in attempt_cols:
                conn.execute("ALTER TABLE attempts ADD COLUMN slurm_state TEXT")
            if "source" not in attempt_cols:
                conn.execute("ALTER TABLE attempts ADD COLUMN source TEXT")
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_attempts_workdir_script
                ON attempts(script_sha256)
            """)

            conn.execute("""
                CREATE TABLE IF NOT EXISTS approval_grants (
                    digest TEXT PRIMARY KEY,
                    cluster TEXT NOT NULL,
                    action TEXT NOT NULL,
                    target_key TEXT NOT NULL,
                    spec_json TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL NOT NULL,
                    consumed_at REAL,
                    attempt_id TEXT,
                    status TEXT NOT NULL DEFAULT 'PREVIEWED',
                    last_error TEXT
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_approval_grants_expires
                ON approval_grants(expires_at)
            """)

            # 产物验收记录：每次 attempt 期望/实际产出的文件
            conn.execute("""
                CREATE TABLE IF NOT EXISTS artifacts (
                    artifact_id TEXT PRIMARY KEY,
                    attempt_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    path_pattern TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    validation_state TEXT NOT NULL DEFAULT 'unchecked',
                    validation_error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id)
                )
            """)

            # 状态变更历史：每次 update_attempt_state 追加一行，便于审计/重放
            conn.execute("""
                CREATE TABLE IF NOT EXISTS attempt_states (
                    state_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    attempt_id TEXT NOT NULL,
                    state TEXT NOT NULL,
                    reason TEXT,
                    recorded_at TEXT NOT NULL,
                    FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id)
                )
            """)

            # 创建索引以加速查询
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_attempts_intent_key
                ON attempts(intent_key)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_attempts_token
                ON attempts(attempt_token)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_attempts_job_id
                ON attempts(job_id)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_artifacts_attempt_id
                ON artifacts(attempt_id)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_attempt_states_attempt_id
                ON attempt_states(attempt_id, state_id)
            """)

            conn.commit()
            logger.info(f"数据库初始化：{self.db_path}")

    def register_intent(self, intent: Intent) -> str:
        """
        注册一个意图

        Args:
            intent: Intent 对象

        Returns:
            intent_key
        """
        intent_key = intent.intent_key()

        with _get_db_connection(self.db_path) as conn:
            try:
                conn.execute("""
                    INSERT INTO intents
                    (intent_key, command, workdir, input_manifest, expected_artifacts, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    intent_key,
                    intent.command,
                    intent.workdir,
                    json.dumps(intent.input_manifest, default=str),
                    json.dumps([asdict(a) for a in intent.expected_artifacts], default=str),
                    datetime.now(timezone.utc).isoformat(),
                ))
                logger.info(f"已注册 intent_key: {intent_key}")
            except sqlite3.IntegrityError:
                logger.debug(f"intent_key 已存在（幂等）: {intent_key}")

        return intent_key

    def create_intent(self, intent: Intent) -> str:
        """
        注册意图并返回 intent_key（与 :meth:`register_intent` 等价的命名）。

        Args:
            intent: Intent 对象

        Returns:
            intent_key
        """
        return self.register_intent(intent)

    def get_or_create_attempt(
        self,
        intent_key: str,
        intent: Optional[Intent] = None,
        force: bool = False,
        resource_fingerprint: Optional[str] = None,
        resource_spec: Optional[ResourceSpec] = None,
    ) -> Attempt:
        """
        幂等获取或创建 attempt（整个决策在单个 BEGIN IMMEDIATE 事务内完成）。

        决策规则（对应设计文档 §6 幂等表）：
        所有入口共用 create_attempt_if_none_active 的原子默认决策。
        force=True 暂不支持，调用时抛出 ValueError。

        Args:
            intent_key: Intent fingerprint
            intent: Intent 对象；提供时会先注册（幂等），其 key 与
                intent_key 不一致时抛出 ValueError
            force: 兼容参数，仅接受 False
            resource_fingerprint: 资源指纹（优先于 resource_spec）
            resource_spec: ResourceSpec，未给 fingerprint 时用它计算

        Returns:
            Attempt（已有或新建）

        Raises:
            ValueError: intent / resource_spec 与 intent_key 不匹配
        """
        if force:
            raise ValueError("force 重算策略尚未开放")
        _warn_deprecated("get_or_create_attempt")
        if intent is not None:
            expected = intent.intent_key()
            if expected != intent_key:
                raise ValueError(
                    f"intent 与 intent_key 不匹配：{expected} != {intent_key}"
                )
            self.register_intent(intent)

        if resource_fingerprint is None:
            resource_fingerprint = (
                resource_spec.fingerprint() if resource_spec is not None else "unknown"
            )

        attempt, _created = self._claim_internal(
            intent_key, resource_fingerprint
        )
        return attempt

    def _active_attempt(self, conn, intent_key: str) -> Optional[Attempt]:
        states = [state.value for state in _ACTIVE_STATES | {AttemptState.NEEDS_RECONCILE}]
        placeholders = ",".join("?" for state in states)
        row = conn.execute(f"""
            SELECT {_ATTEMPT_COLUMNS} FROM attempts
            WHERE intent_key = ? AND state IN ({placeholders})
            ORDER BY attempt_number DESC LIMIT 1
        """, (intent_key, *states)).fetchone()
        return self._row_to_attempt(row) if row is not None else None

    @staticmethod
    def _decision_error(attempt: Attempt) -> Optional[str]:
        state = attempt.state
        if state in {
            AttemptState.SUBMISSION_PENDING, AttemptState.SUBMISSION_UNKNOWN,
            AttemptState.NEEDS_RECONCILE,
        }:
            return f"attempt 状态 {state.value} 未决；必须先 reconcile，禁止重提"
        if state in (AttemptState.COMPLETED_UNVALIDATED, AttemptState.FINISHED_UNVERIFIED):
            return f"attempt 状态 {state.value}，请先 validate"
        if state == AttemptState.LOST:
            return f"attempt 状态 {state.value}，请先人工 resolve"
        if state not in _REUSABLE_STATES:
            return f"attempt 状态 {state.value} 默认阻止重提"
        return None

    def record_job_id(self, attempt_id: str, job_id: str) -> bool:
        """
        记录 sbatch 返回的 job_id。

        若 attempt 仍处于 submission_pending，则推进到 queued 并写 submitted_at；
        其他状态（如 submission_unknown）只补 job_id，不改变状态机。

        Args:
            attempt_id: Attempt ID
            job_id: Slurm Job ID

        Returns:
            True 表示 attempt 存在并已记录
        """
        if job_id is None or str(job_id).strip() == "":
            raise ValueError("job_id 不能为空")
        job_id = str(job_id).strip()
        now = _utc_now_iso()

        with _get_db_connection(self.db_path, immediate=True) as conn:
            row = conn.execute(
                "SELECT state, job_id FROM attempts WHERE attempt_id = ?",
                (str(attempt_id),),
            ).fetchone()
            if row is None:
                logger.warning(f"record_job_id：attempt {attempt_id} 不存在")
                return False
            state = AttemptState(row[0])
            existing_job_id = row[1]
            if existing_job_id is not None and existing_job_id != job_id:
                logger.warning(
                    f"attempt {str(attempt_id)[:8]}... 已有 job_id={existing_job_id}，"
                    f"被 {job_id} 覆盖"
                )

            if state == AttemptState.SUBMISSION_PENDING or state == AttemptState.SUBMISSION_UNKNOWN:
                conn.execute("""
                    UPDATE attempts
                    SET job_id = ?, state = ?, submitted_at = COALESCE(submitted_at, ?)
                    WHERE attempt_id = ?
                """, (job_id, AttemptState.QUEUED.value, now, str(attempt_id)))
                conn.execute("""
                    INSERT INTO attempt_states (attempt_id, state, reason, recorded_at)
                    VALUES (?, ?, ?, ?)
                """, (str(attempt_id), AttemptState.QUEUED.value,
                      f"job_id recorded: {job_id}", now))
            else:
                conn.execute(
                    "UPDATE attempts SET job_id = ? WHERE attempt_id = ?",
                    (job_id, str(attempt_id)),
                )
        logger.info(f"attempt {str(attempt_id)[:8]}... 记录 job_id={job_id}")
        return True

    def reconciliation_lookup(self, attempt_token: str) -> Optional[Attempt]:
        """
        按 attempt token 查找 attempt（对账入口）。

        token 即 sbatch ``--comment rl:<token>`` 的值，Slurm 侧据此反查。

        Args:
            attempt_token: Attempt token（UUID 字符串或 UUID）

        Returns:
            Attempt 或 None
        """
        token = str(attempt_token).strip() if attempt_token is not None else ""
        if not token:
            return None
        with _get_db_connection(self.db_path) as conn:
            try:
                row = conn.execute(
                    f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE attempt_token = ?",
                    (token,),
                ).fetchone()
            except sqlite3.OperationalError:  # pragma: no cover - 表缺失
                return None
        return self._row_to_attempt(row) if row else None

    def get_attempt_history(self, intent_key: str) -> List[Attempt]:
        """
        获取某 intent 的全部 attempt（按尝试号升序）。

        Args:
            intent_key: Intent fingerprint

        Returns:
            List[Attempt]
        """
        with _get_db_connection(self.db_path) as conn:
            rows = conn.execute(f"""
                SELECT {_ATTEMPT_COLUMNS}
                FROM attempts
                WHERE intent_key = ?
                ORDER BY attempt_number ASC
            """, (intent_key,)).fetchall()
        return [self._row_to_attempt(row) for row in rows]

    def get_state_history(self, attempt_id: str) -> List[Dict[str, Any]]:
        """返回 attempt 的状态变更历史（按写入顺序）。"""
        with _get_db_connection(self.db_path) as conn:
            rows = conn.execute("""
                SELECT state, reason, recorded_at
                FROM attempt_states
                WHERE attempt_id = ?
                ORDER BY state_id ASC
            """, (str(attempt_id),)).fetchall()
        return [
            {"state": state, "reason": reason, "recorded_at": recorded_at}
            for state, reason, recorded_at in rows
        ]

    # ------------------------------------------------------------------
    # 统一原子存储接口（供 RunService 使用；公开兼容方法委托至此）
    # ------------------------------------------------------------------

    def get_attempt(self, attempt_id: str) -> Optional[Attempt]:
        with _get_db_connection(self.db_path) as conn:
            row = conn.execute(
                f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE attempt_id = ?",
                (str(attempt_id),),
            ).fetchone()
        return self._row_to_attempt(row) if row else None

    def get_attempt_script(self, attempt_id: str) -> Optional[str]:
        with _get_db_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT script_text FROM attempts WHERE attempt_id = ?",
                (str(attempt_id),),
            ).fetchone()
        return row[0] if row and row[0] is not None else None

    def find_attempt_by_job_id(self, job_id: str) -> Optional[Attempt]:
        with _get_db_connection(self.db_path) as conn:
            row = conn.execute(
                f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE job_id = ? "
                "ORDER BY attempt_number DESC LIMIT 1",
                (str(job_id),),
            ).fetchone()
        return self._row_to_attempt(row) if row else None

    def list_attempts(self, limit: int = 50, state: Optional[AttemptState] = None) -> List[Attempt]:
        limit = max(1, min(int(limit), 500))
        with _get_db_connection(self.db_path) as conn:
            if state is None:
                rows = conn.execute(
                    f"SELECT {_ATTEMPT_COLUMNS} FROM attempts "
                    "ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE state = ? "
                    "ORDER BY created_at DESC LIMIT ?",
                    (state.value, limit),
                ).fetchall()
        return [self._row_to_attempt(row) for row in rows]

    def get_intent_workdir(self, intent_key: str) -> Optional[str]:
        with _get_db_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT workdir FROM intents WHERE intent_key = ?", (intent_key,)
            ).fetchone()
        return row[0] if row else None

    def claim_with_approval(
        self,
        intent_key: str,
        resource_fingerprint: str,
        *,
        script_text: Optional[str] = None,
        script_sha256: Optional[str] = None,
        approval_digest: Optional[str] = None,
        expected_action: str = "submit",
        expected_target_key: Optional[str] = None,
    ) -> tuple[Optional[Attempt], bool, str, Optional[dict]]:
        """在一个 ``BEGIN IMMEDIATE`` 事务内完成审批消费 + 幂等认领。

        Returns:
            ``(attempt, created, status_code, replay)``：
            - ``created=True``：新认领了 attempt（状态为 ``SUBMISSION_PENDING``），
              调用方必须在事务外执行调度器提交。
            - ``status_code='reused'``：已有可复用 attempt（QUEUED/RUNNING/SUCCEEDED），
              若这是本次消费的审批则把 digest 关联到该 attempt；不再调用 sbatch。
            - ``status_code='blocked'``：被策略阻止（失败/取消/未决/需对账等），
              不调用 sbatch；新审批尚未消费，修正原因后可在有效期内继续使用，
              但 ``SUBMISSION_UNKNOWN`` 等对未决状态建议重新对账。
            - ``status_code='replayed'``：审批 digest 已消费过且关联了具体 attempt，
              直接返回该 attempt 的当前记录（不再次调用 sbatch）。
            - ``status_code='approval_invalid'``：审批不存在、过期、参数或目标不符，
              或并发消费后原事务失败；``replay`` 字典含 ``reason`` 说明。
        """
        import time as _time

        now_epoch = _time.time()
        now_iso = datetime.now(timezone.utc).isoformat()
        sha = script_sha256
        if sha is None and script_text is not None:
            import hashlib
            sha = hashlib.sha256(script_text.encode("utf-8")).hexdigest()

        with _get_db_connection(self.db_path, immediate=True) as conn:
            existing_intent = conn.execute(
                "SELECT 1 FROM intents WHERE intent_key = ?", (intent_key,)
            ).fetchone()
            if existing_intent is None:
                raise ValueError(f"intent_key 未注册：{intent_key}；请先注册 intent")

            grant = None
            if approval_digest is not None:
                row = conn.execute(
                    "SELECT digest, cluster, action, target_key, spec_json, expires_at, "
                    "consumed_at, attempt_id, status FROM approval_grants WHERE digest = ?",
                    (approval_digest,),
                ).fetchone()
                if row is None:
                    return None, False, "approval_invalid", {"reason": "approval digest 不存在"}
                (gd, gaction, gtarget, gspec, gexpires, gconsumed, gattempt, _gstatus) = (
                    row[0], row[2], row[3], row[4], row[5], row[6], row[7], row[8],
                )
                if gaction != expected_action:
                    return None, False, "approval_invalid", {"reason": "approval digest 的用途不匹配"}
                if gconsumed is not None or gattempt is not None:
                    if gattempt:
                        arow = conn.execute(
                            f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE attempt_id = ?",
                            (gattempt,),
                        ).fetchone()
                        if arow is not None:
                            attempt = self._row_to_attempt(arow)
                            return attempt, False, "replayed", {
                                "reason": "approval digest 已关联到该 attempt，未重复调用调度器"
                            }
                    return None, False, "approval_invalid", {
                        "reason": "approval digest 已被消费但未找到关联的 attempt"
                    }
                if gexpires <= now_epoch:
                    return None, False, "approval_invalid", {"reason": "approval digest 已过期"}
                if expected_target_key is not None and gtarget != expected_target_key:
                    return None, False, "approval_invalid", {
                        "reason": "approval digest 绑定的目标与当前配置不一致"
                    }
                grant = (gd, gtarget, json.loads(gspec))

            # 在活跃/未决查找时排除刚提交的 REJECTED 旧记录遮蔽较新未决记录的问题：
            # 先看所有未决/活跃 attempt，再看最新 attempt 的状态（与 v0.0.2 决策一致）。
            active = self._active_attempt(conn, intent_key)
            if active is not None:
                # 若同一次审批已经为本 intent 消费过（极少见），直接复用；
                # 对新审批：活跃/未决 attempt 不能再次提交。活跃可复用（QUEUED/RUNNING）复用，
                # 未决（SUBMISSION_UNKNOWN 等）返回 blocked。
                if active.state in _REUSABLE_STATES:
                    if approval_digest is not None:
                        conn.execute(
                            "UPDATE approval_grants SET consumed_at = ?, attempt_id = ?, status = 'REUSED' "
                            "WHERE digest = ? AND consumed_at IS NULL",
                            (now_epoch, str(active.attempt_id), approval_digest),
                        )
                    return active, False, "reused", None
                return active, False, "blocked", {
                    "reason": self._decision_error(active) or f"attempt 状态 {active.state.value} 未决"
                }

            latest_row = conn.execute(
                f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE intent_key = ? "
                "ORDER BY attempt_number DESC LIMIT 1",
                (intent_key,),
            ).fetchone()
            latest = self._row_to_attempt(latest_row) if latest_row else None
            if latest is not None and latest.state not in _RETRY_WITHOUT_FORCE:
                err = self._decision_error(latest)
                if latest.state in _REUSABLE_STATES:
                    if approval_digest is not None:
                        conn.execute(
                            "UPDATE approval_grants SET consumed_at = ?, attempt_id = ?, status = 'REUSED' "
                            "WHERE digest = ? AND consumed_at IS NULL",
                            (now_epoch, str(latest.attempt_id), approval_digest),
                        )
                    return latest, False, "reused", None
                return latest, False, "blocked", {
                    "reason": err or f"attempt 状态 {latest.state.value} 阻止重提"
                }

            attempt_number = latest.attempt_number + 1 if latest else 1
            attempt_id = str(uuid.uuid4())
            attempt_token = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO attempts
                (attempt_id, attempt_number, attempt_token, intent_key, state,
                 created_at, resource_fingerprint, script_sha256, script_text)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    attempt_id, attempt_number, attempt_token, intent_key,
                    AttemptState.SUBMISSION_PENDING.value, now_iso, resource_fingerprint,
                    sha, script_text,
                ),
            )
            conn.execute(
                "INSERT INTO attempt_states (attempt_id, state, reason, recorded_at) VALUES (?, ?, ?, ?)",
                (attempt_id, AttemptState.SUBMISSION_PENDING.value, "attempt claimed", now_iso),
            )
            if approval_digest is not None:
                cursor = conn.execute(
                    "UPDATE approval_grants SET consumed_at = ?, attempt_id = ?, status = 'CONSUMED' "
                    "WHERE digest = ? AND consumed_at IS NULL",
                    (now_epoch, attempt_id, approval_digest),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("并发消费审批凭据冲突，已回滚认领")

            attempt = Attempt(
                attempt_id=uuid.UUID(attempt_id),
                attempt_number=attempt_number,
                attempt_token=uuid.UUID(attempt_token),
                intent_key=intent_key,
                state=AttemptState.SUBMISSION_PENDING,
                resource_fingerprint=resource_fingerprint,
            )
            return attempt, True, "created", None

    def store_approval_grant(
        self,
        *,
        digest: str,
        cluster: str,
        action: str,
        target_key: str,
        spec: dict,
        ttl_sec: float,
    ) -> dict:
        import time as _time

        now_epoch = _time.time()
        created_iso = datetime.now(timezone.utc).isoformat()
        with _get_db_connection(self.db_path, immediate=True) as conn:
            conn.execute(
                "DELETE FROM approval_grants WHERE expires_at < ? AND attempt_id IS NULL",
                (now_epoch,),
            )
            conn.execute(
                """
                INSERT INTO approval_grants
                (digest, cluster, action, target_key, spec_json, created_at, expires_at, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'PREVIEWED')
                """,
                (
                    digest, cluster, action, target_key,
                    json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                    now_epoch, now_epoch + float(ttl_sec),
                ),
            )
        return {
            "digest": digest,
            "cluster": cluster,
            "action": action,
            "created_at": created_iso,
            "expires_at_epoch": now_epoch + float(ttl_sec),
            "expires_in_sec": float(ttl_sec),
        }

    def get_approval_grant(self, digest: str) -> Optional[dict]:
        with _get_db_connection(self.db_path) as conn:
            row = conn.execute(
                "SELECT digest, cluster, action, target_key, spec_json, created_at, "
                "expires_at, consumed_at, attempt_id, status, last_error "
                "FROM approval_grants WHERE digest = ?",
                (digest,),
            ).fetchone()
        if row is None:
            return None
        return {
            "digest": row[0], "cluster": row[1], "action": row[2], "target_key": row[3],
            "spec": json.loads(row[4]), "created_at_epoch": row[5], "expires_at_epoch": row[6],
            "consumed_at_epoch": row[7], "attempt_id": row[8], "status": row[9], "last_error": row[10],
        }

    def note_approval_outcome(self, digest: str, status: str, error: Optional[str] = None) -> None:
        with _get_db_connection(self.db_path, immediate=True) as conn:
            conn.execute(
                "UPDATE approval_grants SET status = ?, last_error = ? WHERE digest = ?",
                (status, error, digest),
            )

    def update_observation(
        self,
        attempt_id: str,
        new_state: AttemptState,
        *,
        reason: Optional[str] = None,
        job_id: Optional[str] = None,
        exit_code: Optional[int] = None,
        slurm_state: Optional[str] = None,
        source: str = "observe",
    ) -> AttemptState:
        """在单个事务内按单调证据规则更新观测状态，返回实际写入后的状态。

        防止并发的迟到对账把已确认的 ``job_id`` 清空、把已确认的终态倒退成
        未决/排队状态，或把已写入的 job_id 替换成冲突的 id（冲突时进入
        ``NEEDS_RECONCILE`` 并保留原 job_id）。
        """
        new_state = _coerce_state(new_state)
        now = _utc_now_iso()
        with _get_db_connection(self.db_path, immediate=True) as conn:
            row = conn.execute(
                f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE attempt_id = ?",
                (str(attempt_id),),
            ).fetchone()
            if row is None:
                raise ValueError(f"attempt 不存在: {attempt_id}")
            current = self._row_to_attempt(row)

            if job_id is not None and current.job_id is not None and current.job_id != str(job_id):
                conn.execute(
                    "UPDATE attempts SET state = ?, reason = ?, slurm_state = COALESCE(?, slurm_state) WHERE attempt_id = ?",
                    (AttemptState.NEEDS_RECONCILE.value, f"job_id 冲突: 账本={current.job_id}, 观测={job_id}", slurm_state, str(attempt_id)),
                )
                conn.execute(
                    "INSERT INTO attempt_states (attempt_id, state, reason, recorded_at) VALUES (?, ?, ?, ?)",
                    (str(attempt_id), AttemptState.NEEDS_RECONCILE.value, f"job_id 冲突 (source={source})", now),
                )
                return AttemptState.NEEDS_RECONCILE

            terminal_current = current.state in _TERMINAL_STATES
            if terminal_current:
                # 终态不被非终态观测覆盖；终态之间允许用更强的完成证据更新
                # （例如 FINISHED_UNVERIFIED -> 经产物验收 SUCCEEDED 由 validate 流程处理，
                # 这里仅允许同证据级别的刷新）。
                if new_state not in _TERMINAL_STATES:
                    return current.state

            effective_job_id = str(job_id) if job_id is not None else current.job_id
            effective_exit = exit_code if exit_code is not None else current.exit_code
            updates: Dict[str, Any] = {
                "state": new_state.value,
                "job_id": effective_job_id,
                "slurm_state": slurm_state,
                "source": source,
            }
            if reason is not None:
                updates["reason"] = str(reason)
            if effective_exit is not None:
                updates["exit_code"] = int(effective_exit)
            if new_state == AttemptState.RUNNING and current.started_at is None:
                updates["started_at"] = now
            if new_state in _TERMINAL_STATES and current.exited_at is None:
                updates["exited_at"] = now
            if effective_job_id is not None and current.submitted_at is None:
                updates["submitted_at"] = now

            set_clause = ", ".join(f"{k} = ?" for k in updates)
            values = list(updates.values()) + [str(attempt_id)]
            conn.execute(f"UPDATE attempts SET {set_clause} WHERE attempt_id = ?", values)
            if new_state != current.state or reason is not None:
                conn.execute(
                    "INSERT INTO attempt_states (attempt_id, state, reason, recorded_at) VALUES (?, ?, ?, ?)",
                    (str(attempt_id), new_state.value, reason or f"observed ({source})", now),
                )
            return new_state

    def close_attempt(
        self,
        attempt_id: str,
        final_state: AttemptState,
        exit_code: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> bool:
        """
        以终态关闭 attempt。

        Args:
            attempt_id: Attempt ID
            final_state: 终态（AttemptState / 名称 / 值）
            exit_code: 进程退出码
            reason: 关闭原因

        Returns:
            True 表示记录已更新；False 表示 attempt 不存在
        """
        final_state = _coerce_state(final_state)
        if final_state not in _TERMINAL_STATES:
            raise ValueError(f"{final_state.value} 不是终态，不能用于 close_attempt")
        return self.update_attempt_state(
            attempt_id,
            final_state,
            reason=reason,
            exit_code=exit_code,
        )

    def find_active_attempt(self, intent_key: str) -> Optional[Attempt]:
        """
        查找活跃的提交尝试（SUBMISSION_PENDING、QUEUED、RUNNING 等）

        Args:
            intent_key: Intent fingerprint

        Returns:
            Attempt 对象或 None
        """
        with _get_db_connection(self.db_path) as conn:
            return self._active_attempt(conn, intent_key)

    def create_attempt(
        self,
        intent_key: str,
        resource_fingerprint: str,
    ) -> Attempt:
        """
        创建新的提交尝试

        提交前调用：分配 attempt_id 和 attempt_token，
        写入 SQLite，确保幂等和对账基础。

        Args:
            intent_key: Intent fingerprint
            resource_fingerprint: ResourceSpec fingerprint

        Returns:
            新建的 Attempt
        """
        _warn_deprecated("create_attempt")
        attempt, _created = self._claim_internal(
            intent_key, resource_fingerprint
        )
        return attempt

    def create_attempt_if_none_active(
        self,
        intent_key: str,
        resource_fingerprint: str,
    ) -> tuple[Attempt, bool]:
        """
        优先复用活跃或未决记录。无记录或最新尝试明确未提交时才新建。

        检查、分配 attempt_number、插入都在同一个 BEGIN IMMEDIATE 事务里，
        并发调用方只会有一个真正创建，其余拿到同一条记录。
        返回 (attempt, created)；created=False 表示返回了已有记录，
        调用方不得再次调用 sbatch。

        Args:
            intent_key: Intent fingerprint
            resource_fingerprint: ResourceSpec fingerprint

        Returns:
            (Attempt, 是否新建)
        """
        _warn_deprecated("create_attempt_if_none_active")
        return self._claim_internal(intent_key, resource_fingerprint)

    def _claim_internal(
        self,
        intent_key: str,
        resource_fingerprint: str,
        *,
        script_text: Optional[str] = None,
        script_sha256: Optional[str] = None,
    ) -> tuple[Attempt, bool]:
        with _get_db_connection(self.db_path, immediate=True) as conn:
            # 立即获取写锁：后来者在此排队，之后看到的是已提交的最新状态
            intent_exists = conn.execute(
                "SELECT 1 FROM intents WHERE intent_key = ?", (intent_key,)
            ).fetchone()
            if intent_exists is None:
                raise ValueError(f"intent_key 未注册：{intent_key}；请先注册 intent")
            active = self._active_attempt(conn, intent_key)
            if active is not None:
                return active, False
            row = conn.execute(f"""
                SELECT {_ATTEMPT_COLUMNS} FROM attempts
                WHERE intent_key = ? ORDER BY attempt_number DESC LIMIT 1
            """, (intent_key,)).fetchone()
            latest = self._row_to_attempt(row) if row else None
            if latest and latest.state not in _RETRY_WITHOUT_FORCE:
                return latest, False

            attempt_number = latest.attempt_number + 1 if latest else 1
            attempt_id = str(uuid.uuid4())
            attempt_token = str(uuid.uuid4())
            created_at = datetime.now(timezone.utc)

            conn.execute("""
                INSERT INTO attempts
                (attempt_id, attempt_number, attempt_token, intent_key, state,
                 created_at, resource_fingerprint, script_sha256, script_text)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                attempt_id,
                attempt_number,
                attempt_token,
                intent_key,
                AttemptState.SUBMISSION_PENDING.value,
                created_at.isoformat(),
                resource_fingerprint,
                script_sha256,
                script_text,
            ))
            conn.execute("""
                INSERT INTO attempt_states (attempt_id, state, reason, recorded_at)
                VALUES (?, ?, ?, ?)
            """, (
                attempt_id,
                AttemptState.SUBMISSION_PENDING.value,
                "attempt created",
                created_at.isoformat(),
            ))
            # 退出 with 时提交：token 在 sbatch 之前已落盘

        logger.info(
            f"已创建 attempt #{attempt_number}（token={attempt_token[:8]}...）"
        )
        return Attempt(
            attempt_id=uuid.UUID(attempt_id),
            attempt_number=attempt_number,
            attempt_token=uuid.UUID(attempt_token),
            intent_key=intent_key,
            state=AttemptState.SUBMISSION_PENDING,
            created_at=created_at,
            resource_fingerprint=resource_fingerprint,
        ), True

    def update_attempt_state(
        self,
        attempt_id: str,
        new_state: AttemptState,
        **kwargs,
    ) -> bool:
        """
        更新提交尝试的状态，并把这次变更追加进 attempt_states 历史。

        Args:
            attempt_id: Attempt ID
            new_state: 新状态（AttemptState / 成员名 / 成员值）
            **kwargs: 可选的 reason、job_id、exit_code；
                以及 started_at / exited_at 等直接覆盖字段

        Returns:
            True 表示确有一条记录被更新；False 表示 attempt 不存在
        """
        new_state = _coerce_state(new_state)
        reason = kwargs.pop("reason", None)
        job_id = kwargs.pop("job_id", None)
        exit_code = kwargs.pop("exit_code", None)
        now = _utc_now_iso()

        updates: Dict[str, Any] = {"state": new_state.value}
        if reason is not None:
            updates["reason"] = str(reason)
        if job_id is not None:
            updates["job_id"] = str(job_id)
        if exit_code is not None:
            updates["exit_code"] = int(exit_code)
        if new_state == AttemptState.RUNNING and "started_at" not in kwargs:
            updates["started_at"] = now
        if new_state in _TERMINAL_STATES and "exited_at" not in kwargs:
            updates["exited_at"] = now

        # 其余关键字直接作为列值写入（例如 submitted_at、resource_fingerprint）
        allowed_extra = {
            "submitted_at", "started_at", "exited_at", "resource_fingerprint",
        }
        for key, value in kwargs.items():
            if key in allowed_extra:
                updates[key] = value

        set_clause = ", ".join(f"{key} = ?" for key in updates)
        values = list(updates.values()) + [str(attempt_id)]

        with _get_db_connection(self.db_path, immediate=True) as conn:
            cursor = conn.execute(
                f"UPDATE attempts SET {set_clause} WHERE attempt_id = ?", values
            )
            changed = cursor.rowcount > 0
            if changed:
                conn.execute("""
                    INSERT INTO attempt_states (attempt_id, state, reason, recorded_at)
                    VALUES (?, ?, ?, ?)
                """, (str(attempt_id), new_state.value, reason if reason is None
                      else str(reason), now))
            logger.info(
                f"已更新 attempt {str(attempt_id)[:8]}... 状态为 {new_state.value}"
            )
            return changed

    def _get_last_attempt_number(self, intent_key: str) -> int:
        """查询同一 intent 的最后一次尝试号"""
        with _get_db_connection(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT MAX(attempt_number) FROM attempts WHERE intent_key = ?
            """, (intent_key,))

            result = cursor.fetchone()
            return result[0] or 0

    def submit(
        self,
        intent: Intent,
        resource_spec: ResourceSpec,
        script_path: str,
    ) -> SubmissionResult:
        """
        完整提交流程（高级 API）

        流程：
        1. 注册 intent（幂等）
        2. 检查是否已有活跃 attempt
        3. 如无，创建新 attempt 并提交
        4. 返回 SubmissionResult

        Args:
            intent: 计算意图
            resource_spec: 资源规格
            script_path: Slurm 脚本路径

        Returns:
            SubmissionResult（包含 job_id、attempt_id、state）
        """
        _warn_deprecated("submit")
        script_text: Optional[str] = None
        script_sha: Optional[str] = None
        if isinstance(script_path, str) and script_path.strip().startswith("#!"):
            script_text = script_path
            import hashlib
            script_sha = hashlib.sha256(script_text.encode("utf-8")).hexdigest()
        else:
            try:
                raw_script = Path(script_path).read_text(encoding="utf-8")
                script_text = raw_script
                import hashlib
                script_sha = hashlib.sha256(raw_script.encode("utf-8")).hexdigest()
            except (OSError, UnicodeError, ValueError):
                pass

        intent_key = self.register_intent(intent)
        resource_fp = resource_spec.fingerprint()

        # 原子地"已有活跃则返回，否则创建"（提交前已持久化 token）
        attempt, created = self._claim_internal(
            intent_key, resource_fp, script_text=script_text, script_sha256=script_sha
        )
        if not created:
            decision_error = self._decision_error(attempt)
            return SubmissionResult(
                success=decision_error is None,
                attempt_id=str(attempt.attempt_id),
                job_id=attempt.job_id,
                state=attempt.state,
                attempt_token=attempt.attempt_token,
                error_message=decision_error,
            )

        # 验收口径按 attempt 记录（不参与 intent_key）
        if intent.expected_artifacts:
            self.record_artifacts(
                str(attempt.attempt_id), intent.expected_artifacts, replace=True
            )

        # 调用后端 sbatch（保持兼容入口原契约；脚本内容已随 attempt 落盘）
        try:
            can_read_local = script_text is not None and not str(script_path).startswith(("/remote/", "/nfs"))
            if can_read_local and type(self.backend).__name__ == "SSHBackend":
                result = self.backend.submit(script_text, str(attempt.attempt_token))
                if result.success:
                    job_id = result.job_id
                elif result.state == AttemptState.REJECTED:
                    raise SbatchRejected(result.error_message or "sbatch rejected")
                else:
                    raise SbatchOutcomeUnknown(result.error_message or "submission outcome unknown")
            else:
                job_id = self.backend.sbatch(script_path, str(attempt.attempt_token))
        except SbatchRejected as e:
            # Slurm 明确拒绝，作业没有入队
            self.update_attempt_state(
                str(attempt.attempt_id),
                AttemptState.REJECTED,
                reason=str(e),
            )
            logger.warning(f"sbatch 被拒绝：{e}")
            return SubmissionResult(
                success=False,
                attempt_id=str(attempt.attempt_id),
                job_id=None,
                state=AttemptState.REJECTED,
                error_message=str(e),
                attempt_token=attempt.attempt_token,
            )
        except SbatchOutcomeUnknown as e:
            # 结果未知：作业可能已提交，禁止自动重提
            self.update_attempt_state(
                str(attempt.attempt_id),
                AttemptState.SUBMISSION_UNKNOWN,
                reason=str(e),
            )
            logger.warning(f"sbatch 结果未知：{e}")
            return SubmissionResult(
                success=False,
                attempt_id=str(attempt.attempt_id),
                job_id=None,
                state=AttemptState.SUBMISSION_UNKNOWN,
                error_message=str(e),
                attempt_token=attempt.attempt_token,
            )

        if job_id:
            # 更新 attempt 状态
            self.update_attempt_state(
                str(attempt.attempt_id),
                AttemptState.QUEUED,
                reason="Successfully submitted to Slurm",
                job_id=job_id,
            )
            logger.info(f"已提交到 Slurm（job_id={job_id}）")

            return SubmissionResult(
                success=True,
                attempt_id=str(attempt.attempt_id),
                job_id=job_id,
                state=AttemptState.QUEUED,
                attempt_token=attempt.attempt_token,
            )

        # 后端没抛异常却没给 job_id：无法确认 Slurm 是否已接受作业，
        # 按结果未知处理，禁止自动重提，交给对账。
        reason = "sbatch returned no job_id without raising; outcome unknown"
        self.update_attempt_state(
            str(attempt.attempt_id),
            AttemptState.SUBMISSION_UNKNOWN,
            reason=reason,
        )
        logger.warning(reason)
        return SubmissionResult(
            success=False,
            attempt_id=str(attempt.attempt_id),
            job_id=None,
            state=AttemptState.SUBMISSION_UNKNOWN,
            error_message=reason,
            attempt_token=attempt.attempt_token,
        )

    def reconcile(self, intent_key: str) -> ReconciliationResult:
        """
        对账：查询 Slurm 作业状态并更新 attempt

        流程：
        1. 查找活跃 attempt
        2. 按 token 对账（查询 Slurm）
        3. 根据对账结果更新 attempt 状态

        Args:
            intent_key: Intent fingerprint

        Returns:
            ReconciliationResult
        """
        active = self.find_active_attempt(intent_key)
        if not active:
            logger.info(f"未找到活跃 attempt（intent_key={intent_key}）")
            return ReconciliationResult(
                matched=0,
                job_id=None,
                new_state=AttemptState.SUBMISSION_UNKNOWN,
                message="未找到活跃 attempt",
            )

        # 按 token 对账
        result = self.backend.reconcile_by_token(str(active.attempt_token))

        if result.matched == 1:
            # 单匹配：更新 job_id 和状态
            job_id = result.job_id
            new_state = result.new_state

            self.update_attempt_state(
                str(active.attempt_id),
                new_state,
                reason=f"Reconciled from Slurm: {result.message}",
                job_id=job_id,
            )

            logger.info(
                f"对账成功（job_id={job_id}, state={new_state.value}）"
            )

            return ReconciliationResult(
                matched=1,
                job_id=job_id,
                new_state=new_state,
                message=f"对账成功",
            )
        else:
            # 0 匹配或多匹配：保留未知状态
            logger.warning(
                f"对账冲突（matched={result.matched}）"
            )

            if result.matched == 0:
                receipt = self._read_exit_receipt(active)
                if receipt is not None:
                    receipt_job_id = receipt["slurm_job_id"]
                    if active.job_id is not None and active.job_id != receipt_job_id:
                        self.update_attempt_state(
                            str(active.attempt_id), AttemptState.NEEDS_RECONCILE,
                            reason="Exit receipt job_id conflicts with ledger",
                        )
                        return ReconciliationResult(
                            matched=0, job_id=None,
                            new_state=AttemptState.NEEDS_RECONCILE,
                            message="Exit receipt conflicts with ledger job_id",
                        )
                    self.update_attempt_state(
                        str(active.attempt_id), AttemptState.FINISHED_UNVERIFIED,
                        reason="Recovered from validated exit receipt",
                        job_id=receipt_job_id, exit_code=receipt["exit_code"],
                    )
                    return ReconciliationResult(
                        matched=0, job_id=receipt_job_id, job_ids=[receipt_job_id],
                        new_state=AttemptState.FINISHED_UNVERIFIED,
                        message="Recovered from exit receipt; artifact validation required",
                    )
                self.update_attempt_state(
                    str(active.attempt_id),
                    AttemptState.SUBMISSION_UNKNOWN,
                    reason="Job not found in Slurm queue",
                )
            elif result.matched > 1:
                # 多匹配：账本必须与返回值一致。不传 job_id，保留原值作为证据，
                # 不择一；NEEDS_RECONCILE 仍属"未决"状态，submit() 不会重提。
                self.update_attempt_state(
                    str(active.attempt_id),
                    AttemptState.NEEDS_RECONCILE,
                    reason=(
                        f"Token matched {result.matched} Slurm jobs; "
                        "manual reconciliation required"
                    ),
                )

            return result

    def _read_exit_receipt(self, attempt: Attempt) -> Optional[Dict[str, Any]]:
        """读取远端本地文件系统中已落盘的退出回执（仅在本账本与 workdir 同机可读时有效）。"""
        workdir = self.get_intent_workdir(attempt.intent_key)
        if not isinstance(workdir, str) or not workdir.strip():
            return None
        path = Path(workdir) / ".runledger" / str(attempt.attempt_id) / "receipt.exited.json"
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, UnicodeError):
            return None
        if not isinstance(data, dict):
            return None
        job_id = data.get("slurm_job_id")
        exit_code = data.get("exit_code")
        if (data.get("event_type") != "exited"
                or not isinstance(job_id, str) or not job_id.isdigit()
                or isinstance(exit_code, bool) or not isinstance(exit_code, int)):
            return None
        return {"slurm_job_id": job_id, "exit_code": exit_code}

    def _row_to_attempt(self, row: tuple) -> Attempt:
        """将数据库行转换为 Attempt 对象"""
        (attempt_id, attempt_number, attempt_token, job_id, state_str,
         created_at_str, submitted_at_str, started_at_str, exited_at_str,
         exit_code, reason, resource_fingerprint, intent_key) = row

        return Attempt(
            attempt_id=uuid.UUID(attempt_id),
            attempt_number=attempt_number,
            attempt_token=uuid.UUID(attempt_token),
            intent_key=intent_key,
            job_id=job_id,
            state=AttemptState(state_str),
            created_at=datetime.fromisoformat(created_at_str),
            submitted_at=datetime.fromisoformat(submitted_at_str) if submitted_at_str else None,
            started_at=datetime.fromisoformat(started_at_str) if started_at_str else None,
            exited_at=datetime.fromisoformat(exited_at_str) if exited_at_str else None,
            exit_code=exit_code,
            reason=reason,
            resource_fingerprint=resource_fingerprint,
        )

    # ------------------------------------------------------------------
    # 产物（artifacts）
    # ------------------------------------------------------------------

    def record_artifacts(
        self,
        attempt_id: str,
        artifacts: Iterable[Artifact],
        replace: bool = False,
    ) -> List[str]:
        """
        为 attempt 写入期望/实际产物记录。

        Args:
            attempt_id: Attempt ID
            artifacts: Artifact 对象序列
            replace: True 时先清空该 attempt 已有的产物记录

        Returns:
            写入的 artifact_id 列表
        """
        now = _utc_now_iso()
        artifact_ids: List[str] = []
        rows = []
        for artifact in artifacts:
            artifact_id = str(uuid.uuid4())
            artifact_ids.append(artifact_id)
            validation_state = artifact.validation_state
            if isinstance(validation_state, ArtifactValidationState):
                validation_state = validation_state.value
            rows.append((
                artifact_id,
                str(attempt_id),
                artifact.name,
                artifact.path_pattern,
                artifact.description or "",
                str(validation_state),
                artifact.validation_error,
                now,
                now,
            ))

        with _get_db_connection(self.db_path, immediate=True) as conn:
            if replace:
                conn.execute(
                    "DELETE FROM artifacts WHERE attempt_id = ?", (str(attempt_id),)
                )
            conn.executemany("""
                INSERT INTO artifacts
                (artifact_id, attempt_id, name, path_pattern, description,
                 validation_state, validation_error, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, rows)
        return artifact_ids

    def get_artifacts(self, attempt_id: str) -> List[Dict[str, Any]]:
        """返回 attempt 的产物记录。"""
        with _get_db_connection(self.db_path) as conn:
            rows = conn.execute(f"""
                SELECT {_ARTIFACT_COLUMNS}
                FROM artifacts
                WHERE attempt_id = ?
                ORDER BY created_at ASC, name ASC
            """, (str(attempt_id),)).fetchall()
        keys = ("name", "path_pattern", "description", "validation_state",
                "validation_error", "created_at", "updated_at")
        return [dict(zip(keys, row)) for row in rows]

    def update_artifact_validation(
        self,
        attempt_id: str,
        name: str,
        validation_state: ArtifactValidationState,
        validation_error: Optional[str] = None,
    ) -> bool:
        """更新某个产物的验收结果。"""
        if not isinstance(validation_state, ArtifactValidationState):
            validation_state = ArtifactValidationState(validation_state)
        with _get_db_connection(self.db_path, immediate=True) as conn:
            cursor = conn.execute("""
                UPDATE artifacts
                SET validation_state = ?, validation_error = ?, updated_at = ?
                WHERE attempt_id = ? AND name = ?
            """, (validation_state.value, validation_error, _utc_now_iso(),
                  str(attempt_id), name))
            return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # 旧 ht-vasp JSON Ledger 兼容
    # ------------------------------------------------------------------

    def _load_legacy_ledger_if_present(self, legacy_path: Optional[str] = None) -> int:
        """
        若存在旧 ht-vasp JSON Ledger，则只读地导入到 SQLite（幂等）。

        旧格式::

            {"schema_version": 1,
             "kind": "htvasp.slurm_intent_ledger",
             "entries": [{"intent_key": ..., "state": "submitted",
                          "job_id": ..., "command": ..., "work_dir": ..., ...}]}

        也接受直接以 list 作为根节点的文件。源文件不会被修改。

        Returns:
            导入的条目数（文件不存在时返回 0）
        """
        candidates: List[Path] = []
        if legacy_path is not None:
            candidates.append(Path(legacy_path).expanduser())
        else:
            candidates.extend(Path(p).expanduser() for p in _LEGACY_LEDGER_CANDIDATES)

        path = next((p for p in candidates if p.is_file()), None)
        if path is None:
            return 0
        try:
            with open(path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (OSError, ValueError) as exc:
            logger.warning(f"读取旧 ledger {path} 失败，跳过：{exc}")
            return 0

        if isinstance(payload, dict):
            kind = payload.get("kind")
            if kind is not None and kind != "htvasp.slurm_intent_ledger":
                logger.warning(f"旧 ledger {path} kind={kind!r} 不受支持，跳过")
                return 0
            version = payload.get("schema_version")
            if version is not None and version != 1:
                logger.warning(f"旧 ledger {path} schema_version={version!r} 不受支持，跳过")
                return 0
            entries = payload.get("entries") or payload.get("intents") or []
        elif isinstance(payload, list):
            entries = payload
        else:
            logger.warning(f"旧 ledger {path} 结构无法识别，跳过")
            return 0

        if not isinstance(entries, list):
            logger.warning(f"旧 ledger {path} entries 不是列表，跳过")
            return 0

        imported = 0
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            try:
                if self._import_legacy_entry(entry):
                    imported += 1
            except Exception:  # pragma: no cover - 单条失败不影响其余
                logger.warning(f"导入旧 ledger 条目失败：{entry!r}", exc_info=True)
        if imported:
            logger.info(f"已从旧 ledger {path} 导入 {imported} 条记录")
        return imported

    def _import_legacy_entry(self, entry: Dict[str, Any]) -> bool:
        """把单条旧 ledger 记录合并进 SQLite；已存在（同 intent_key）则跳过。"""
        intent_key = entry.get("intent_key") or entry.get("intent_hash")
        if not intent_key:
            return False
        workdir = entry.get("workdir") or entry.get("work_dir") or "/"
        command = entry.get("command") or ""
        created_at = str(entry.get("created_at") or entry.get("updated_at") or _utc_now_iso())
        state = _map_legacy_state(entry.get("state"))
        job_id = entry.get("job_id")
        attempt_token = entry.get("attempt_token") or str(uuid.uuid4())
        reason = entry.get("reason") or "imported from legacy ht-vasp ledger"
        resource_fingerprint = entry.get("resource_fingerprint") or "legacy"

        with _get_db_connection(self.db_path, immediate=True) as conn:
            exists = conn.execute(
                "SELECT 1 FROM attempts WHERE intent_key = ? LIMIT 1", (intent_key,)
            ).fetchone()
            if exists:
                return False
            conn.execute("""
                INSERT OR IGNORE INTO intents
                (intent_key, command, workdir, input_manifest, expected_artifacts, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (
                intent_key,
                command,
                workdir,
                json.dumps(entry.get("input_manifest") or {}, default=str),
                json.dumps(entry.get("expected_artifacts") or [], default=str),
                created_at,
            ))
            attempt_id = str(uuid.uuid4())
            conn.execute("""
                INSERT INTO attempts
                (attempt_id, attempt_number, attempt_token, job_id, intent_key,
                 state, created_at, submitted_at, resource_fingerprint, reason)
                VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                attempt_id,
                str(attempt_token),
                None if job_id is None else str(job_id),
                intent_key,
                state.value,
                created_at,
                created_at if job_id is not None else None,
                resource_fingerprint,
                reason,
            ))
            conn.execute("""
                INSERT INTO attempt_states (attempt_id, state, reason, recorded_at)
                VALUES (?, ?, ?, ?)
            """, (attempt_id, state.value, reason, created_at))
        return True

    # ------------------------------------------------------------------
    # 旧 ht-vasp submit_command 兼容包装
    # ------------------------------------------------------------------

    def submit_command(
        self,
        command: str,
        config: Any,
        conda_env: Optional[str] = None,
        workdir: Optional[str] = None,
        *,
        script_path: Optional[str] = None,
    ) -> Optional[str]:
        """
        旧 ht-vasp API 兼容包装：提交一条 shell 命令，返回 job_id。

        ``config`` 可以是 :class:`runledger.models.SlurmConfig`，也可以是旧 API
        的配置对象（dataclass / dict / 任意带同名属性的对象）。支持两种字段
        命名：65 版（cpu/memory(MB|"96G")/gpu/time/...）以及旧项目的
        （cpus_per_task/memory/nodes/ntasks/gpus_per_task/time_limit/...）。

        命令以 ``bash -lc '<command>'`` 执行；若给出 ``conda_env``，脚本开头会
        ``conda activate <env>``。这里只生成脚本交给 ``backend.sbatch``，不在
        远端写文件；``script_path`` 未给出时用临时文件。

        Returns:
            job_id 字符串；Slurm 明确拒绝或结果未知时返回 None
            （对应 attempt 分别记为 rejected / submission_unknown）
        """
        _warn_deprecated("submit_command")
        resource_spec = self._resource_spec_from_config(config)
        cmd_string = str(command).strip()
        if not cmd_string:
            raise ValueError("command 不能为空")

        env_name = conda_env
        if env_name is None:
            env_name = _config_value(config, "conda_env", default=None)
        if env_name is not None and not _CONDA_ENV_RE.match(str(env_name)):
            raise ValueError(f"非法的 conda 环境名: {env_name!r}")

        job_name = str(
            _config_value(config, "job_name", default=None) or "runledger-job"
        ).strip()
        output = str(
            _config_value(config, "output", default=None) or f"{job_name}.out"
        ).strip()
        error = str(
            _config_value(config, "error", default=None) or f"{job_name}.err"
        ).strip()
        for label, value in (("job_name", job_name), ("output", output), ("error", error)):
            if not value or "\n" in value or "\r" in value:
                raise ValueError(f"非法的 {label}: {value!r}")
        # job_name 由下面的显式 #SBATCH 行负责，避免在 flags 里重复
        resource_spec.job_name = None

        resolved_workdir = workdir or _config_value(
            config, "workdir", "work_dir", default=None
        )
        if resolved_workdir is None:
            raise ValueError("缺少 workdir（旧 API 的 workdir / work_dir 均可）")
        resolved_workdir = str(resolved_workdir)
        if not PurePosixPath(resolved_workdir).is_absolute():
            raise ValueError(f"workdir 必须是绝对路径: {resolved_workdir!r}")

        flags = " ".join(resource_spec.to_sbatch_flags())
        script_lines = [
            "#!/bin/bash",
            f"#SBATCH --job-name={job_name}",
            f"#SBATCH --output={output}",
            f"#SBATCH --error={error}",
        ]
        if flags:
            script_lines.append(f"#SBATCH {flags}")
        script_lines.extend([
            "set -euo pipefail",
        ])
        if env_name is not None:
            script_lines.extend([
                'if command -v conda >/dev/null 2>&1; then',
                f"    eval \"$(conda shell.bash hook)\"",
                f"    conda activate {env_name}",
                "fi",
            ])
        script_lines.extend([
            f"cd {shlex.quote(resolved_workdir)}",
            f"bash -lc {shlex.quote(cmd_string)}",
            "",
        ])
        script_text = "\n".join(script_lines)

        intent = Intent(
            command=cmd_string,
            workdir=resolved_workdir,
            input_manifest={},
            expected_artifacts=[],
        )
        intent_key = self.register_intent(intent)

        # 先落盘 attempt（token 已提交），再生成脚本、再 sbatch
        import hashlib
        attempt, created = self._claim_internal(
            intent_key, resource_spec.fingerprint(),
            script_text=script_text,
            script_sha256=hashlib.sha256(script_text.encode("utf-8")).hexdigest(),
        )
        if not created:
            error = self._decision_error(attempt)
            if error:
                logger.warning("submit_command：%s", error)
                return None
            logger.info(
                f"submit_command：intent {intent_key} 已有 attempt "
                f"#{attempt.attempt_number}（{attempt.state.value}），"
                f"返回现有 job_id={attempt.job_id}"
            )
            return attempt.job_id

        script_file: Optional[Path] = None
        try:
            if script_path is not None:
                Path(script_path).write_text(script_text, encoding="utf-8")
                submit_target = script_path
            else:
                fd, tmp_name = tempfile.mkstemp(
                    prefix="runledger_", suffix=".sh"
                )
                os.close(fd)
                Path(tmp_name).write_text(script_text, encoding="utf-8")
                script_file = Path(tmp_name)
                submit_target = tmp_name

            job_id = self.backend.sbatch(submit_target, str(attempt.attempt_token))
        except SbatchRejected as exc:
            self.update_attempt_state(
                str(attempt.attempt_id), AttemptState.REJECTED, reason=str(exc)
            )
            logger.warning(f"submit_command：sbatch 被拒绝：{exc}")
            return None
        except SbatchOutcomeUnknown as exc:
            self.update_attempt_state(
                str(attempt.attempt_id), AttemptState.SUBMISSION_UNKNOWN,
                reason=str(exc),
            )
            logger.warning(f"submit_command：sbatch 结果未知：{exc}")
            return None
        except Exception as exc:
            self.update_attempt_state(
                str(attempt.attempt_id), AttemptState.SUBMISSION_UNKNOWN,
                reason=f"script preparation failed: {exc}",
            )
            raise
        finally:
            if script_file is not None:
                try:
                    script_file.unlink()
                except OSError:  # pragma: no cover
                    pass

        if not job_id:
            self.update_attempt_state(
                str(attempt.attempt_id), AttemptState.SUBMISSION_UNKNOWN,
                reason="sbatch returned empty job id",
            )
            return None

        self.record_job_id(str(attempt.attempt_id), str(job_id))
        logger.info(f"submit_command：job_id={job_id}（attempt={attempt.attempt_id}）")
        return str(job_id)

    @staticmethod
    def _resource_spec_from_config(config: Any) -> ResourceSpec:
        """把新旧两种配置形态统一映射为 ResourceSpec。"""
        if isinstance(config, ResourceSpec):
            return ResourceSpec(**config.to_dict())

        # 65 版命名：SlurmConfig(NamedTuple) 或同名字段的对象
        has_new_fields = (
            isinstance(config, SlurmConfig)
            or _has_field(config, "cpu")
            or _has_field(config, "memory_gb")
        )
        if has_new_fields:
            memory_value = _config_value(config, "memory", default=2048)
            if isinstance(memory_value, str) and not memory_value.strip().isdigit():
                # 混用：新式对象但 memory 写成 "96G"；按 GiB 解析后回到 MB
                memory_value = int(round(_parse_memory_gb(memory_value) * 1024))
            return SlurmConfig(
                cpu=int(_config_value(config, "cpu", default=1) or 1),
                memory=int(memory_value),
                gpu=int(_config_value(config, "gpu", default=0) or 0),
                time=_config_value(config, "time", default=60),
                partition=str(_config_value(config, "partition", default="partCPU")),
                nodelist=_config_value(config, "nodelist", default=None),
                _warn=False,
            ).to_resource_spec()

        # 旧项目命名
        cpus = int(
            _config_value(config, "cpus_per_task", default=None)
            or _config_value(config, "ntasks", default=None)
            or 1
        )
        if cpus <= 0:
            raise ValueError(f"非法 CPU 数: {cpus}")
        memory_gb = _parse_memory_gb(_config_value(config, "memory", default=None))
        time_limit = _parse_time_limit_minutes(
            _config_value(config, "time_limit", "time", default=None)
        )
        partition = str(_config_value(config, "partition", default="partCPU"))

        gres = _config_value(config, "gres", default=None)
        gpus_per_task = _config_value(config, "gpus_per_task", default=None)
        if gres:
            gres_text = str(gres)
            gpu_count = 0
            if gres_text.startswith("gpu"):
                tail = gres_text.split(":", 1)[1] if ":" in gres_text else "1"
                match = re.search(r"(\d+)$", tail)
                gpu_count = int(match.group(1)) if match else 1
            return ResourceSpec(
                cpu=cpus, memory_gb=memory_gb, gpu_count=gpu_count,
                time_limit_min=time_limit, partition=partition,
                nodelist=_config_value(config, "nodelist", default=None),
                account=_config_value(config, "account", default=None),
                qos=_config_value(config, "qos", default=None),
                job_name=_config_value(config, "job_name", default=None),
                gres=gres_text,
            )
        return ResourceSpec(
            cpu=cpus,
            memory_gb=memory_gb,
            gpu_count=int(gpus_per_task or 0),
            time_limit_min=time_limit,
            partition=partition,
            nodelist=_config_value(config, "nodelist", default=None),
            account=_config_value(config, "account", default=None),
            qos=_config_value(config, "qos", default=None),
            job_name=_config_value(config, "job_name", default=None),
        )


def _has_field(config: Any, name: str) -> bool:
    """配置对象是否定义了字段/键/属性 ``name``。"""
    if isinstance(config, dict):
        return name in config
    if hasattr(config, "_fields") and name in getattr(config, "_fields"):
        return True
    return hasattr(config, name)


def _config_value(config: Any, *names: str, default: Any = None) -> Any:
    """按顺序从 dict / 属性中取第一个存在的值。"""
    for name in names:
        if isinstance(config, dict):
            if name in config and config[name] is not None:
                return config[name]
            continue
        if hasattr(config, name):
            value = getattr(config, name)
            if value is not None:
                return value
    return default


def get_cpu_config(**overrides: Any) -> SlurmConfig:
    """返回默认 CPU 分区配置（旧 API ``get_cpu_config`` 的对应实现）。"""
    _warn_deprecated("get_cpu_config")
    defaults: Dict[str, Any] = {
        "cpu": 4,
        "memory": 4096,
        "gpu": 0,
        "time": 60,
        "partition": "partCPU",
        "nodelist": None,
    }
    defaults.update(overrides)
    defaults["_warn"] = False
    return SlurmConfig(**defaults)


def get_gpu_config(**overrides: Any) -> SlurmConfig:
    """返回默认 GPU 分区配置。"""
    _warn_deprecated("get_gpu_config")
    defaults: Dict[str, Any] = {
        "cpu": 4,
        "memory": 16384,
        "gpu": 1,
        "time": 240,
        "partition": "partGPU",
        "nodelist": None,
    }
    defaults.update(overrides)
    defaults["_warn"] = False
    return SlurmConfig(**defaults)


__all__ = [
    "DEFAULT_DB_PATH",
    "SlurmJobManagerLedger",
    "get_cpu_config",
    "get_gpu_config",
]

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
        conn.execute("PRAGMA journal_mode = WAL")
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
                 legacy_ledger_path: str = None):
        """
        初始化账本

        Args:
            db_path: SQLite 数据库文件路径；None 时用
                ``~/.runledger/ledger.db``（429pro 上即
                ``/nfs_hdd/2025/gaominliang/.runledger/ledger.db``）
            backend: Slurm 后端（默认创建 LocalBackend）
            legacy_ledger_path: 旧 ht-vasp JSON Ledger 路径；None 时尝试默认位置
        """
        self.db_path = Path(db_path) if db_path is not None else DEFAULT_DB_PATH
        self.backend = backend or LocalBackend()
        self._init_db()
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
        - 最新 attempt 为 SUBMISSION_PENDING / SUBMISSION_UNKNOWN /
          NEEDS_RECONCILE：返回它，绝不自动重提（force 也不覆盖）
        - 最新 attempt 为 QUEUED / RUNNING：返回它
        - 最新 attempt 为 REJECTED / NOT_SUBMITTED：创建新 attempt
        - 最新 attempt 为其余终态：force=True 时创建新 attempt，否则返回旧的

        Args:
            intent_key: Intent fingerprint
            intent: Intent 对象；提供时会先注册（幂等），其 key 与
                intent_key 不一致时抛出 ValueError
            force: 是否允许在失败终态之后重试
            resource_fingerprint: 资源指纹（优先于 resource_spec）
            resource_spec: ResourceSpec，未给 fingerprint 时用它计算

        Returns:
            Attempt（已有或新建）

        Raises:
            ValueError: intent / resource_spec 与 intent_key 不匹配
        """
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

        attempt_id = str(uuid.uuid4())
        attempt_token = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc)

        with _get_db_connection(self.db_path, immediate=True) as conn:
            # attempts.intent_key 有外键约束：intent 未注册时给出明确错误，
            # 而不是让 sqlite3.IntegrityError 冒出来
            intent_row = conn.execute(
                "SELECT 1 FROM intents WHERE intent_key = ?", (intent_key,)
            ).fetchone()
            if intent_row is None:
                raise ValueError(
                    f"intent_key 未注册：{intent_key}；请先调用 create_intent() "
                    f"或传入 intent 参数"
                )

            row = conn.execute(f"""
                SELECT {_ATTEMPT_COLUMNS}
                FROM attempts
                WHERE intent_key = ?
                ORDER BY attempt_number DESC
                LIMIT 1
            """, (intent_key,)).fetchone()

            if row is not None:
                latest = self._row_to_attempt(row)
                # 进行中或等待对账的 attempt 一律复用：force 也不能覆盖
                if latest.state in _ACTIVE_STATES or latest.state == AttemptState.NEEDS_RECONCILE:
                    logger.debug(
                        f"intent {intent_key} 最新 attempt #{latest.attempt_number} "
                        f"处于 {latest.state.value}，复用"
                    )
                    return latest
                retryable = (
                    latest.state in _RETRY_WITHOUT_FORCE
                    or (force and latest.state != AttemptState.SUCCEEDED)
                )
                if not retryable:
                    logger.debug(
                        f"intent {intent_key} 最新 attempt #{latest.attempt_number} "
                        f"处于 {latest.state.value}（force={force}），复用"
                    )
                    return latest

            max_row = conn.execute(
                "SELECT MAX(attempt_number) FROM attempts WHERE intent_key = ?",
                (intent_key,),
            ).fetchone()
            attempt_number = (max_row[0] or 0) + 1

            conn.execute("""
                INSERT INTO attempts
                (attempt_id, attempt_number, attempt_token, intent_key, state,
                 created_at, resource_fingerprint)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                attempt_id,
                attempt_number,
                attempt_token,
                intent_key,
                AttemptState.SUBMISSION_PENDING.value,
                created_at.isoformat(),
                resource_fingerprint,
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

        logger.info(
            f"已创建 attempt #{attempt_number}（intent={intent_key}，"
            f"token={attempt_token[:8]}...）"
        )
        return Attempt(
            attempt_id=uuid.UUID(attempt_id),
            attempt_number=attempt_number,
            attempt_token=uuid.UUID(attempt_token),
            intent_key=intent_key,
            state=AttemptState.SUBMISSION_PENDING,
            created_at=created_at,
            resource_fingerprint=resource_fingerprint,
        )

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
        # 进行中 + 需要人工对账的 attempt 都算"活跃"：
        # 前者继续跟踪，后者交给 reconcile() 重新对账，二者都不应触发重提
        active_states = [
            state.value for state in _ACTIVE_STATES
        ] + [AttemptState.NEEDS_RECONCILE.value]

        with _get_db_connection(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT attempt_id, attempt_number, attempt_token, job_id, state,
                       created_at, submitted_at, started_at, exited_at,
                       exit_code, reason, resource_fingerprint, intent_key
                FROM attempts
                WHERE intent_key = ? AND state IN ({})
                ORDER BY attempt_number DESC
                LIMIT 1
            """.format(",".join("?" * len(active_states))),
                (intent_key, *active_states)
            )

            row = cursor.fetchone()
            if row:
                return self._row_to_attempt(row)

        return None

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
        attempt, _created = self.create_attempt_if_none_active(
            intent_key, resource_fingerprint
        )
        return attempt

    def create_attempt_if_none_active(
        self,
        intent_key: str,
        resource_fingerprint: str,
    ) -> tuple[Attempt, bool]:
        """
        原子地"已有活跃 attempt 则返回它，否则创建新 attempt"

        检查、分配 attempt_number、插入都在同一个 BEGIN IMMEDIATE 事务里，
        并发调用方只会有一个真正创建，其余拿到同一条记录。
        返回 (attempt, created)；created=False 表示复用了已有活跃记录，
        调用方不得再次调用 sbatch。

        Args:
            intent_key: Intent fingerprint
            resource_fingerprint: ResourceSpec fingerprint

        Returns:
            (Attempt, 是否新建)
        """
        # NEEDS_RECONCILE 也视为"未决"：sbatch 结果不明时不得再次提交
        active_states = [
            state.value for state in _ACTIVE_STATES
        ] + [AttemptState.NEEDS_RECONCILE.value]

        attempt_id = str(uuid.uuid4())
        attempt_token = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc)

        with _get_db_connection(self.db_path, immediate=True) as conn:
            # 立即获取写锁：后来者在此排队，之后看到的是已提交的最新状态
            row = conn.execute("""
                SELECT attempt_id, attempt_number, attempt_token, job_id, state,
                       created_at, submitted_at, started_at, exited_at,
                       exit_code, reason, resource_fingerprint, intent_key
                FROM attempts
                WHERE intent_key = ? AND state IN ({})
                ORDER BY attempt_number DESC
                LIMIT 1
            """.format(",".join("?" * len(active_states))),
                (intent_key, *active_states),
            ).fetchone()

            if row:
                existing = self._row_to_attempt(row)
                logger.info(
                    f"已有活跃 attempt #{existing.attempt_number}"
                    f"（状态={existing.state.value}），复用"
                )
                return existing, False

            max_row = conn.execute(
                "SELECT MAX(attempt_number) FROM attempts WHERE intent_key = ?",
                (intent_key,),
            ).fetchone()
            attempt_number = (max_row[0] or 0) + 1

            conn.execute("""
                INSERT INTO attempts
                (attempt_id, attempt_number, attempt_token, intent_key, state,
                 created_at, resource_fingerprint)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                attempt_id,
                attempt_number,
                attempt_token,
                intent_key,
                AttemptState.SUBMISSION_PENDING.value,
                created_at.isoformat(),
                resource_fingerprint,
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
        intent_key = self.register_intent(intent)
        resource_fp = resource_spec.fingerprint()

        # 原子地"已有活跃则返回，否则创建"（提交前已持久化 token）
        attempt, created = self.create_attempt_if_none_active(intent_key, resource_fp)
        if not created:
            return SubmissionResult(
                success=True,
                attempt_id=str(attempt.attempt_id),
                job_id=attempt.job_id,
                state=attempt.state,
                attempt_token=attempt.attempt_token,
            )

        # 验收口径按 attempt 记录（不参与 intent_key）
        if intent.expected_artifacts:
            self.record_artifacts(
                str(attempt.attempt_id), intent.expected_artifacts, replace=True
            )

        # 调用后端 sbatch
        try:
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
        attempt, created = self.create_attempt_if_none_active(
            intent_key, resource_spec.fingerprint()
        )
        if not created:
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
    defaults: Dict[str, Any] = {
        "cpu": 4,
        "memory": 4096,
        "gpu": 0,
        "time": 60,
        "partition": "partCPU",
        "nodelist": None,
    }
    defaults.update(overrides)
    return SlurmConfig(**defaults)


def get_gpu_config(**overrides: Any) -> SlurmConfig:
    """返回默认 GPU 分区配置。"""
    defaults: Dict[str, Any] = {
        "cpu": 4,
        "memory": 16384,
        "gpu": 1,
        "time": 240,
        "partition": "partGPU",
        "nodelist": None,
    }
    defaults.update(overrides)
    return SlurmConfig(**defaults)


__all__ = [
    "DEFAULT_DB_PATH",
    "SlurmJobManagerLedger",
    "get_cpu_config",
    "get_gpu_config",
]

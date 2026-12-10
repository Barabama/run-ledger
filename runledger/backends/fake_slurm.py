"""
FakeSlurmBackend: 用于测试的内存中 Slurm 模拟器 / In-memory Slurm simulator.

目的
----
在不接触真实 Slurm、不建立 SSH 连接的前提下，复现 Run Ledger 关心的
全部 Slurm 行为与故障场景。测试因此可以在 Windows 上、在 CI 中、以
确定性的方式运行。

支持的能力
----------
* ``sbatch`` 提交（含延迟、明确拒绝、结果未知）
* ``squeue`` 全量查询、按 ``rl:<attempt_token>`` comment 查询
* 状态机 ``PENDING -> RUNNING -> COMPLETED``（也可终结于 FAILED）
* 两种时间模型：

  - **墙钟模型（默认）**：``squeue`` 时按真实时间自动推进状态，
    兼容 ``tests/test_core.py`` 中依赖 ``time.sleep`` 的旧用例；
  - **确定性模型**：由测试显式调用 :meth:`advance_state_deterministic`
    一步一步推进，完全不依赖真实时间，适合做精确断言。

需要覆盖的测试场景
------------------
1. **同一 intent 的并发提交，只有一次 sbatch 成功**
   - ``submit(..., attempt_token=T)``：同一个 token 的并发调用只有一个
     能创建作业，其余抛 :class:`FakeSlurmDuplicateSubmission`；
   - ``submit(..., intent_key=K)``：同一个 intent 只要还有 PENDING/RUNNING
     的作业，第二个提交就抛 :class:`FakeSlurmDuplicateIntent`。
   - 检查点：``backend.sbatch_calls`` 与 ``squeue_by_token`` 的结果。
2. **提交后 SSH 断开，但 Slurm 已接受作业**
   - 构造 ``timeout_after_accept=True``：作业会进入 ``_jobs``，随后
     ``submit`` 抛 :class:`~runledger.errors.SbatchOutcomeUnknown`。
     Ledger 应转为 ``SUBMISSION_UNKNOWN``，并通过 token 对账找回 job_id。
3. **作业从 squeue 消失（MinJobAge 超时）**
   - :meth:`vanish` 精确移除单个作业；
   - :meth:`simulate_min_job_age` 模拟 Slurm 清理已终结的作业；
   - ``disappearance_rate`` 按 job_id 稳定地随机消失。
4. **同一个 token 出现多个匹配（本不应发生）**
   - :meth:`force_duplicate_token` 人为制造第二个带相同 comment 的作业；
     ``reconcile_by_token`` 必须返回 ``matched > 1`` 与
     ``AttemptState.NEEDS_RECONCILE``。

线程安全
--------
所有会读写内部表的方法都持有 ``self._lock``（``threading.RLock``）。
并发提交时，"检查 token 是否已存在"与"创建作业"在同一个临界区内完成，
因此"只有一次成功"是原子保证，而不是概率保证。

设计边界
--------
本模拟器只实现 Run Ledger 实际使用的 Slurm 子集：没有分区/资源调度、
没有依赖、没有数组作业。任何未被模拟的参数（例如 ``ResourceSpec``）
都不会影响这里的行为。
"""

from __future__ import annotations

import logging
import random
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Dict, List, Optional, Tuple

from ..errors import SbatchOutcomeUnknown, SbatchRejected
from ..models import AttemptState, JobRecord, ReconciliationResult

__all__ = [
    "FakeJob",
    "FakeSlurmBackend",
    "SlurmState",
    "FakeSlurmError",
    "FakeSlurmJobNotFound",
    "FakeSlurmDuplicateSubmission",
    "FakeSlurmDuplicateIntent",
]


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Slurm 状态
# ---------------------------------------------------------------------------


class SlurmState(StrEnum):
    """
    Slurm 作业状态 / Raw Slurm job state.

    取值与 ``squeue --format=%T`` 的输出一致。使用 :class:`enum.StrEnum`
    而不是 ``(str, Enum)``：前者的 ``str(member)`` 就是状态值本身
    （``"RUNNING"``），后者在 Python 3.11+ 会得到 ``"SlurmState.RUNNING"``，
    写入 ``JobRecord.slurm_state`` 时会污染数据。

    这也与 ``docs/planning/05-core-data-model.md`` 中的设计一致。
    """

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"
    CANCELLED = "CANCELLED"
    NODE_FAIL = "NODE_FAIL"
    OUT_OF_MEMORY = "OUT_OF_MEMORY"
    NOT_FOUND = "NOT_FOUND"  # squeue/scontrol 已查不到（仅用于对账结果）


# 这些状态一旦进入就不再变化。状态机只允许从非终结状态推进。
TERMINAL_SLURM_STATES = frozenset(
    {
        SlurmState.COMPLETED,
        SlurmState.FAILED,
        SlurmState.TIMEOUT,
        SlurmState.CANCELLED,
        SlurmState.NODE_FAIL,
        SlurmState.OUT_OF_MEMORY,
    }
)


# ---------------------------------------------------------------------------
# 故障注入异常
# ---------------------------------------------------------------------------


class FakeSlurmError(Exception):
    """Fake Slurm 故障注入异常基类 / Base class for fake-only failures."""


class FakeSlurmJobNotFound(FakeSlurmError):
    """
    请求的 job_id 不在模拟器的作业表中。

    只继承 ``FakeSlurmError``（而不是 ``KeyError``），使 ``str(e)`` 保持
    人类可读的错误文本，不附加 ``KeyError`` 的引号包装。
    """

    def __init__(self, job_id: str):
        message = f"FakeSlurm 中不存在 job_id={job_id!r}"
        super().__init__(message)
        self.message = message
        self.job_id = job_id


class FakeSlurmDuplicateSubmission(FakeSlurmError):
    """
    同一个 attempt_token 被重复提交。

    真实 Slurm 不会按 comment 去重，重复提交会创建两个作业——这正是
    Run Ledger 要防止的事故。模拟器默认**严格**拒绝重复 token，使
    "同一 attempt 只允许一次 sbatch" 成为可测试的硬约束。
    """

    def __init__(self, attempt_token: str, existing_job_id: str):
        super().__init__(
            f"attempt_token={attempt_token!r} 已提交过，"
            f"既有 job_id={existing_job_id}"
        )
        self.attempt_token = attempt_token
        self.existing_job_id = existing_job_id


class FakeSlurmDuplicateIntent(FakeSlurmError):
    """同一个 intent_key 已有活跃作业时再次提交。"""

    def __init__(self, intent_key: str, existing_job_id: str):
        super().__init__(
            f"intent_key={intent_key!r} 已有活跃作业 job_id={existing_job_id}"
        )
        self.intent_key = intent_key
        self.existing_job_id = existing_job_id


# ---------------------------------------------------------------------------
# 作业记录
# ---------------------------------------------------------------------------


@dataclass
class FakeJob:
    """
    模拟的 Slurm 作业 / One simulated Slurm job.

    字段分三组：

    1. **对外的 Slurm 视图**（会进入 :class:`JobRecord`）：
       ``job_id`` / ``slurm_state`` / ``submit_time`` / ``start_time`` /
       ``end_time`` / ``exit_code`` / ``reason`` / ``comment``。
    2. **模拟器内部簿记**：``created_at``（墙钟创建时刻）、``token``
       （从 comment 解析出的裸 token）、``state_history``、``terminal_at_wall``。
    3. **确定性时间模型**：``start_at`` / ``exit_at`` / ``virtual_time`` /
       ``scheduled_exit_code`` / ``manual_clock``。时间单位都是"提交后的
       虚拟秒数"，与真实时钟无关。
    """

    # -- Slurm 视图 ------------------------------------------------------
    job_id: str
    slurm_state: str  # SlurmState 的字符串值
    submit_time: str  # ISO-8601（带时区）
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    exit_code: Optional[int] = None
    reason: Optional[str] = None
    comment: Optional[str] = None  # 通常为 "rl:<attempt_token>"

    # -- 模拟器内部 ------------------------------------------------------
    created_at: float = field(default_factory=time.time)
    token: Optional[str] = None
    state_history: List[str] = field(default_factory=list)
    # 进入终结状态时的墙钟时间，供 simulate_min_job_age 使用
    terminal_at_wall: Optional[float] = None

    # -- 确定性时间模型 --------------------------------------------------
    #: 提交后经过多少"虚拟秒"进入 RUNNING（0 表示立即可运行）
    start_at: float = 0.0
    #: 提交后经过多少"虚拟秒"进入终结状态；None 表示永续运行
    exit_at: Optional[float] = None
    #: 终结时的退出码：0 -> COMPLETED，非 0 -> FAILED
    scheduled_exit_code: int = 0
    #: 当前虚拟时钟（秒）
    virtual_time: float = 0.0
    #: True 时 ``_simulate_state_change`` 不再按墙钟推进（确定性模式）
    manual_clock: bool = False

    def __post_init__(self) -> None:
        """记录初始状态，保证 state_history 从创建时就可用。"""
        if not self.state_history:
            self.state_history.append(str(self.slurm_state))

    def to_job_record(self) -> JobRecord:
        """
        转成对外只读快照。

        ``last_updated`` 是查询时刻；其余时间戳保持作业自身的值。
        """
        return JobRecord(
            job_id=self.job_id,
            slurm_state=str(self.slurm_state),
            submit_time=self.submit_time,
            start_time=self.start_time,
            end_time=self.end_time,
            exit_code=self.exit_code,
            reason=self.reason,
            comment=self.comment,
            last_updated=datetime.now(timezone.utc).isoformat(),
        )


# ---------------------------------------------------------------------------
# 后端
# ---------------------------------------------------------------------------


class FakeSlurmBackend:
    """
    内存中的 Slurm 后端 / In-memory Slurm backend for tests.

    使用建议::

        backend = FakeSlurmBackend(latency_sec=0.0, deterministic=True)
        token = str(uuid.uuid4())
        job_id, state = backend.submit("job.sh", token)     # PENDING
        backend.set_job_exit_time(job_id, offset_seconds=60)
        assert backend.advance_state_deterministic(job_id) == SlurmState.RUNNING
        assert backend.advance_state_deterministic(job_id) == SlurmState.COMPLETED
        assert backend.squeue_by_token(token)[0].job_id == job_id

    故障注入参数（构造时开启，整场测试有效）：

    ==============================  =====================================
    参数                             效果
    ==============================  =====================================
    ``reject_all``                  每次 sbatch 都抛 ``SbatchRejected``
    ``timeout_all``                 每次 sbatch 都抛 ``SbatchOutcomeUnknown``
    ``timeout_after_accept``        作业入库后仍抛 ``SbatchOutcomeUnknown``
                                    （模拟 SSH 断开、响应丢失）
    ``disappearance_rate``           作业从 squeue 消失的概率（0-1）
    ``dedupe_by_token``             重复 token 返回既有 job_id，而不是报错
    ==============================  =====================================
    """

    def __init__(
        self,
        latency_sec: float = 0.1,
        reject_all: bool = False,
        timeout_all: bool = False,
        disappearance_rate: float = 0.0,
        timeout_after_accept: bool = False,
        dedupe_by_token: bool = False,
        deterministic: bool = False,
        start_delay_sec: float = 0.0,
        default_runtime_sec: Optional[float] = None,
        pending_to_running_sec: float = 0.5,
        running_to_completed_sec: float = 1.5,
    ):
        """
        初始化模拟器。

        Args:
            latency_sec: 模拟 sbatch 的耗时（秒）。``submit`` 会在锁外
                sleep 这段时长以暴露并发竞争；``sbatch`` 保持旧行为，
                在锁内 sleep。
            reject_all: 所有提交都明确拒绝（作业不入队）。
            timeout_all: 所有提交都"结果未知"（作业不入队）。
            disappearance_rate: 作业在 squeue 中消失的概率。按 job_id
                固定种子，保证同一作业的查询结果稳定。
            timeout_after_accept: 作业入表后仍抛 ``SbatchOutcomeUnknown``。
            dedupe_by_token: 重复 token 时返回既有 job_id（真实 Slurm 不会
                这样，仅为测试幂等路径保留；默认关闭）。
            deterministic: 为 True 时，新作业使用确定性时间模型
                （``manual_clock=True``），``squeue`` 不按墙钟自动推进。
            start_delay_sec: 确定性模型中 PENDING -> RUNNING 的等待秒数。
            default_runtime_sec: 确定性模型中默认的运行时长；``None`` 表示
                未调用 ``set_job_exit_time`` 时作业永远停在 RUNNING。
            pending_to_running_sec: 墙钟模型下 PENDING -> RUNNING 的阈值。
            running_to_completed_sec: 墙钟模型下 RUNNING -> COMPLETED 的阈值。
        """
        if not 0.0 <= disappearance_rate <= 1.0:
            raise ValueError("disappearance_rate 必须在 [0, 1] 区间内")
        if latency_sec < 0:
            raise ValueError("latency_sec 不能为负数")
        if start_delay_sec < 0:
            raise ValueError("start_delay_sec 不能为负数")
        if default_runtime_sec is not None and default_runtime_sec < 0:
            raise ValueError("default_runtime_sec 不能为负数")

        self.latency_sec = float(latency_sec)
        self.reject_all = bool(reject_all)
        self.timeout_all = bool(timeout_all)
        self.timeout_after_accept = bool(timeout_after_accept)
        self.disappearance_rate = float(disappearance_rate)
        self.dedupe_by_token = bool(dedupe_by_token)

        self.deterministic = bool(deterministic)
        self.start_delay_sec = float(start_delay_sec)
        self.default_runtime_sec = (
            None if default_runtime_sec is None else float(default_runtime_sec)
        )
        self.pending_to_running_sec = float(pending_to_running_sec)
        self.running_to_completed_sec = float(running_to_completed_sec)

        # job_id -> FakeJob。即使作业从 squeue 消失，这里仍保留记录，
        # 以便测试断言"Slurm 曾经接受过它"。
        self._jobs: Dict[str, FakeJob] = {}
        # attempt_token -> job_id。token 是 Run Ledger 的恢复锚点，
        # 一旦占用就不再释放（包括作业消失之后）。
        self._token_to_job: Dict[str, str] = {}
        # intent_key -> job_id（仅当 submit 显式传入 intent_key 时维护）
        self._intent_to_job: Dict[str, str] = {}
        # 已从 squeue 消失的 job_id（模拟 MinJobAge 清理，且无 sacct）
        self._vanished: set[str] = set()

        self._lock = threading.RLock()
        self._next_job_id = 1000
        # 累计 sbatch 调用次数（含被拒绝/超时的调用），用于断言
        # "并发提交只发生一次 sbatch"。
        self.sbatch_calls = 0

    # ------------------------------------------------------------------
    # 提交
    # ------------------------------------------------------------------

    def sbatch(self, script_path: str, attempt_token: str = None) -> Optional[str]:
        """
        模拟 ``sbatch <script>``（旧接口，返回 job_id 或 None）。

        行为与真实后端保持一致：

        * ``reject_all`` -> ``SbatchRejected``（明确未入队）；
        * ``timeout_all`` -> ``SbatchOutcomeUnknown``（可能未入队）；
        * ``timeout_after_accept`` -> 作业先入表，再抛
          ``SbatchOutcomeUnknown``（模拟 SSH 断开、响应丢失）；
        * ``dedupe_by_token`` -> 重复 token 返回既有 job_id。

        Args:
            script_path: 脚本路径。模拟器不读取文件内容，仅用于日志。
            attempt_token: 写入 Slurm comment 的 ``rl:<token>``。

        Returns:
            job_id；当 ``timeout_all`` 为真时不返回（抛异常）。
        """
        token = None if attempt_token is None else str(attempt_token)

        # 旧行为：在锁内 sleep。并发测试请用 submit()。
        with self._lock:
            self.sbatch_calls += 1

            # 真实 Slurm 不会按 comment 去重；仅在显式开启时才模拟幂等。
            if self.dedupe_by_token and token and token in self._token_to_job:
                job_id = self._token_to_job[token]
                logger.info(
                    "[FakeSlurm] token 已存在，返回既有 job_id=%s（去重已开启）",
                    job_id,
                )
                return job_id

            time.sleep(self.latency_sec)

            if self.reject_all:
                # 进程正常退出且报错：作业没有入队
                raise SbatchRejected("fake: sbatch rejected", returncode=1)

            if self.timeout_all:
                # 请求发出后无响应，作业未入表（结果未知，但实际未接受）
                raise SbatchOutcomeUnknown("fake: sbatch timed out")

            job = self._create_job_locked(
                script=script_path,
                token=token,
                intent_key=None,
                manual_clock=False,
            )

            if self.timeout_after_accept:
                # Slurm 已接受作业，但客户端没有收到 job_id（SSH 中断场景）
                raise SbatchOutcomeUnknown("fake: sbatch accepted but response lost")

            return job.job_id

    def submit(
        self,
        script: str,
        attempt_token: str,
        timeout: float = 120,
        *,
        intent_key: Optional[str] = None,
    ) -> Tuple[str, SlurmState]:
        """
        模拟一次 ``sbatch``，返回 ``(job_id, state)``。

        与 :meth:`sbatch` 的区别：

        * 返回作业被接受后的初始状态（通常为 ``PENDING``）；
        * 支持 ``timeout``：当模拟耗时超过该值时，按"结果未知"处理；
        * ``attempt_token`` 是硬唯一键：同一 token 只允许成功提交一次；
        * 可选 ``intent_key``：同一 intent 的活跃作业唯一。

        并发语义
        --------
        ``timeout`` 判断与 sleep 在锁外完成，但"重复检查 + 创建作业"在
        同一临界区内完成。因此 N 个线程用同一 token 并发调用时，恰好
        一个返回 ``(job_id, PENDING)``，其余抛
        :class:`FakeSlurmDuplicateSubmission`（除非 ``dedupe_by_token``
        开启，此时返回同一个 job_id）。

        Args:
            script: 脚本路径或内容（模拟器只记录不使用）。
            attempt_token: 提交 token；会成为 ``rl:<token>`` comment。
            timeout: sbatch 超时（秒）。模拟耗时超过它即视为超时。
            intent_key: 可选的意图键，用于"同一 intent 只允许一个活跃作业"
                的测试场景。

        Returns:
            ``(job_id, SlurmState.PENDING)``。

        Raises:
            ValueError: ``attempt_token`` 为空，或 ``timeout`` 为负。
            FakeSlurmDuplicateSubmission: token 已有作业且未开启去重。
            FakeSlurmDuplicateIntent: intent 已有活跃作业且未开启去重。
            SbatchRejected: ``reject_all`` 开启。
            SbatchOutcomeUnknown: 超时、``timeout_all`` 或
                ``timeout_after_accept``。
        """
        if attempt_token is None or not str(attempt_token).strip():
            raise ValueError("submit() 需要非空的 attempt_token")
        if timeout is None or float(timeout) < 0:
            raise ValueError("timeout 不能为负数")

        token = str(attempt_token).strip()
        timeout = float(timeout)

        # --- 锁外：模拟网络往返耗时 ------------------------------------
        # 若耗时已超过超时阈值，就不再真的等待（否则测试会等 120 秒），
        # 直接按"结果未知"处理。
        timed_out = self.timeout_all or (self.latency_sec > timeout)
        if not timed_out and self.latency_sec > 0:
            time.sleep(self.latency_sec)

        with self._lock:
            self.sbatch_calls += 1

            # --- 重复 token：严格模式抛错，去重模式返回既有作业 --------
            existing_id = self._token_to_job.get(token)
            if existing_id is not None:
                if self.dedupe_by_token:
                    existing = self._jobs[existing_id]
                    logger.info(
                        "[FakeSlurm] submit: token 已存在，返回既有 job_id=%s",
                        existing_id,
                    )
                    return existing_id, SlurmState(existing.slurm_state)
                raise FakeSlurmDuplicateSubmission(token, existing_id)

            # --- 同一 intent 的活跃作业唯一 -----------------------------
            if intent_key is not None:
                active_id = self._intent_to_job.get(intent_key)
                if active_id is not None and self._is_live_locked(active_id):
                    if self.dedupe_by_token:
                        existing = self._jobs[active_id]
                        logger.info(
                            "[FakeSlurm] submit: intent 已有活跃作业，"
                            "返回既有 job_id=%s",
                            active_id,
                        )
                        return active_id, SlurmState(existing.slurm_state)
                    raise FakeSlurmDuplicateIntent(intent_key, active_id)

            # --- 明确拒绝：作业没有入队 --------------------------------
            if self.reject_all:
                raise SbatchRejected("fake: sbatch rejected", returncode=1)

            # --- 超时且未接受：作业没有入队 ----------------------------
            if timed_out and not self.timeout_after_accept:
                raise SbatchOutcomeUnknown(
                    f"fake: sbatch timed out after {timeout:g}s"
                )

            job = self._create_job_locked(
                script=script,
                token=token,
                intent_key=intent_key,
                manual_clock=self.deterministic,
            )

            # --- 已接受但客户端没收到响应（超时/SSH 断开） -------------
            if timed_out or self.timeout_after_accept:
                raise SbatchOutcomeUnknown(
                    "fake: sbatch accepted but response lost"
                )

            logger.info(
                "[FakeSlurm] submit 接受 job_id=%s，token=%s，state=PENDING",
                job.job_id,
                token,
            )
            return job.job_id, SlurmState.PENDING

    def _create_job_locked(
        self,
        *,
        script: Optional[str],
        token: Optional[str],
        intent_key: Optional[str],
        manual_clock: bool,
    ) -> FakeJob:
        """
        在已持有锁的前提下创建作业并登记索引。

        这是"检查 + 创建"原子区间的实现细节；调用方必须持有 ``_lock``。
        """
        job_id = str(self._next_job_id)
        self._next_job_id += 1

        job = FakeJob(
            job_id=job_id,
            slurm_state=SlurmState.PENDING.value,
            submit_time=datetime.now(timezone.utc).isoformat(),
            comment=f"rl:{token}" if token else None,
            token=token,
            start_at=self.start_delay_sec,
            exit_at=self.default_runtime_sec,
            manual_clock=manual_clock,
        )
        self._jobs[job_id] = job
        if token:
            self._token_to_job[token] = job_id
        if intent_key is not None:
            self._intent_to_job[intent_key] = job_id

        logger.debug(
            "[FakeSlurm] 创建 job_id=%s（script=%r，manual_clock=%s）",
            job_id,
            script,
            manual_clock,
        )
        return job

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------

    def squeue(self) -> List[JobRecord]:
        """
        模拟 ``squeue``：返回全部可见作业的快照。

        默认（墙钟模型）会先按真实时间推进每个作业的状态；确定性模型
        （``manual_clock=True`` 的作业）只反映当前虚拟状态。
        """
        with self._lock:
            visible = self._visible_jobs_locked()
            for job in visible:
                self._simulate_state_change(job)

            records = [job.to_job_record() for job in visible]
            logger.info("[FakeSlurm] squeue 返回 %d 条记录", len(records))
            return records

    def squeue_by_token(self, attempt_token: str) -> List[JobRecord]:
        """
        按 ``rl:<attempt_token>`` comment 查询作业。

        匹配是 **token 精确相等**，不是子串匹配：token ``"ab"`` 不会
        匹配 ``"rl:abc"``。Comment 被手工改写成其他形式时不会命中。

        Args:
            attempt_token: 提交 token（``str`` 或 ``uuid.UUID`` 均可）。

        Returns:
            匹配的 :class:`JobRecord` 列表；0 条表示已被清理或从未提交。
        """
        token = None if attempt_token is None else str(attempt_token)
        if not token:
            return []

        with self._lock:
            matches: List[JobRecord] = []
            for job in self._visible_jobs_locked():
                if self._effective_token(job) != token:
                    continue
                self._simulate_state_change(job)
                matches.append(job.to_job_record())

            logger.info(
                "[FakeSlurm] squeue_by_token=%s 返回 %d 条记录",
                token,
                len(matches),
            )
            return matches

    def reconcile_by_token(self, attempt_token: str) -> ReconciliationResult:
        """
        按 token 对账，返回 :class:`ReconciliationResult`。

        三种结果与 Ledger 的恢复策略一一对应：

        * ``matched == 0``：未找到。可能从未提交，也可能超过 MinJobAge
          被清理。Ledger 保持 ``SUBMISSION_UNKNOWN``，不自动重提。
        * ``matched == 1``：唯一匹配，可安全采用该 job_id。
        * ``matched > 1``：多匹配，说明系统已出现不一致，标记
          ``NEEDS_RECONCILE`` 并要求人工介入。
        """
        with self._lock:
            matches = self.squeue_by_token(attempt_token)

            if len(matches) == 0:
                return ReconciliationResult(
                    matched=0,
                    job_id=None,
                    job_ids=[],
                    new_state=AttemptState.SUBMISSION_UNKNOWN,
                    message="未在 squeue 中找到作业（可能因 MinJobAge 被清理或未提交）",
                )

            if len(matches) == 1:
                job_record = matches[0]
                new_state = self._state_from_slurm(job_record.slurm_state)
                return ReconciliationResult(
                    matched=1,
                    job_id=job_record.job_id,
                    job_ids=[job_record.job_id],
                    new_state=new_state,
                    message=(
                        f"找到作业 {job_record.job_id}，"
                        f"状态={job_record.slurm_state}"
                    ),
                )

            # 多匹配（通常不应发生，但如果发生就是冲突）
            job_ids = [record.job_id for record in matches]
            return ReconciliationResult(
                matched=len(matches),
                job_id=None,
                job_ids=job_ids,
                new_state=AttemptState.NEEDS_RECONCILE,
                message=f"多匹配冲突：找到 {len(matches)} 个作业，需手动介入",
            )

    # ------------------------------------------------------------------
    # 确定性状态推进
    # ------------------------------------------------------------------

    def advance_state_deterministic(self, job_id: str) -> SlurmState:
        """
        将作业沿状态机推进 **一步**，返回推进后的状态。

        状态机::

            PENDING --(一次调用)--> RUNNING --(一次调用)--> COMPLETED/FAILED

        规则：

        * 每次调用只做一次状态转移，绝不依赖真实时间；
        * PENDING -> RUNNING 使用 ``start_at`` 虚拟时刻；
        * RUNNING -> 终结状态需要先调用 :meth:`set_job_exit_time`；
          未设置时作业停在 RUNNING（模拟长作业）；
        * 终结状态由 ``scheduled_exit_code`` 决定：0 -> COMPLETED，非 0
          -> FAILED；
        * 已处于终结状态时，重复调用是幂等的，直接返回当前状态。

        第一次调用会把作业切换为"手工时钟"（``manual_clock=True``），
        从此 ``squeue`` 不再按墙钟自动推进它。

        Args:
            job_id: 作业 ID。

        Returns:
            推进后的 :class:`SlurmState`。

        Raises:
            FakeSlurmJobNotFound: 作业不存在。
        """
        with self._lock:
            job = self._jobs.get(str(job_id))
            if job is None:
                raise FakeSlurmJobNotFound(str(job_id))

            # 一旦手工推进，就退出墙钟模型，避免两种时间源互相干扰。
            job.manual_clock = True

            state = SlurmState(job.slurm_state)

            if state in TERMINAL_SLURM_STATES:
                return state

            if state is SlurmState.PENDING:
                self._enter_running_locked(job)
                return SlurmState(job.slurm_state)

            if state is SlurmState.RUNNING:
                if job.exit_at is None:
                    # 没有计划退出时间：保持 RUNNING，等待 set_job_exit_time。
                    return SlurmState.RUNNING
                # 若 set_job_exit_time 是在作业已经 RUNNING 之后才调用的，
                # 偏移量会落在过去。把它重新锚定为"从现在起再运行
                # max(0, exit_at - virtual_time) 秒"，保证时间戳单调：
                # start_time <= end_time。正常顺序（先设退出时间再推进）
                # 下 virtual_time < exit_at，这里不会改变任何行为。
                remaining = job.exit_at - job.virtual_time
                if remaining < 0:
                    remaining = 0.0
                job.exit_at = job.virtual_time + remaining
                self._enter_terminal_locked(job)
                return SlurmState(job.slurm_state)

            # 其他非终结状态（如未来新增）不做隐式转换。
            return state

    def set_job_exit_time(
        self,
        job_id: str,
        offset_seconds: float,
        *,
        exit_code: int = 0,
    ) -> None:
        """
        安排作业在提交后 ``offset_seconds`` 虚拟秒退出。

        只设置"何时退出、以什么退出码退出"，不立即改变状态；随后每次
        :meth:`advance_state_deterministic` 会消耗一个状态转移。

        退出码默认为 0（``COMPLETED``）。传非 0 则终结为 ``FAILED``：

        ``set_job_exit_time(job_id, 60, exit_code=2)`` -> ``FAILED``。

        Args:
            job_id: 作业 ID。
            offset_seconds: 相对提交时刻的偏移（秒），必须 >= 0。
            exit_code: 退出码；0 为成功，非 0 为失败（关键字参数）。

        Raises:
            FakeSlurmJobNotFound: 作业不存在。
            ValueError: ``offset_seconds`` 为负数。
        """
        offset = float(offset_seconds)
        if offset < 0:
            raise ValueError("offset_seconds 不能为负数")

        with self._lock:
            job = self._jobs.get(str(job_id))
            if job is None:
                raise FakeSlurmJobNotFound(str(job_id))
            job.exit_at = offset
            job.scheduled_exit_code = int(exit_code)
            # 注意：这里不强制 manual_clock，调用方可能仍希望墙钟推进；
            # 一旦调用 advance_state_deterministic，就会切换为手工时钟。

    # ------------------------------------------------------------------
    # 消失 / MinJobAge
    # ------------------------------------------------------------------

    def vanish(self, job_id: str) -> None:
        """
        让单个作业从 squeue 消失（模拟超过 MinJobAge 被清理，且无 sacct）。

        作业记录仍保留在 ``_jobs`` 中，但 :meth:`squeue` 与
        :meth:`squeue_by_token` 不再返回它。对账因此得到 0 匹配。
        """
        with self._lock:
            job_id = str(job_id)
            if job_id not in self._jobs:
                raise FakeSlurmJobNotFound(job_id)
            self._vanished.add(job_id)
            logger.info("[FakeSlurm] job_id=%s 已从队列消失", job_id)

    def simulate_min_job_age(
        self, older_than_seconds: Optional[float] = None
    ) -> int:
        """
        模拟 Slurm 的 MinJobAge 清理：让已终结的作业从 squeue 消失。

        Args:
            older_than_seconds: 只清理终结时间早于该秒数的作业。
                ``None`` 表示清理所有已终结作业。

        Returns:
            本次新消失的作业数量。
        """
        if older_than_seconds is not None and older_than_seconds < 0:
            raise ValueError("older_than_seconds 不能为负数")

        now = time.time()
        with self._lock:
            count = 0
            for job in self._jobs.values():
                if job.job_id in self._vanished:
                    continue
                if SlurmState(job.slurm_state) not in TERMINAL_SLURM_STATES:
                    continue
                reference = job.terminal_at_wall or job.created_at
                if (
                    older_than_seconds is not None
                    and now - reference < older_than_seconds
                ):
                    continue
                self._vanished.add(job.job_id)
                count += 1
            logger.info("[FakeSlurm] MinJobAge 清理了 %d 个作业", count)
            return count

    def force_duplicate_token(self, attempt_token: str) -> str:
        """
        人为制造"同一 token 多个作业"的异常数据（用于对账冲突测试）。

        复制该 token 当前可见的第一个作业，生成一个新的 job_id。新作业
        不进入 ``_token_to_job`` 索引（索引仍指向原作业），因此只有
        comment 层面出现重复，正是要模拟的事故形态。

        Args:
            attempt_token: 已存在的 token。

        Returns:
            新（重复）作业的 job_id。

        Raises:
            FakeSlurmJobNotFound: 该 token 没有任何作业。
        """
        token = str(attempt_token)
        with self._lock:
            source_id = self._token_to_job.get(token)
            if source_id is None:
                # 兼容直接注入 comment 的作业（例如旧测试的构造方式）
                for job in self._jobs.values():
                    if self._effective_token(job) == token:
                        source_id = job.job_id
                        break
            if source_id is None:
                raise FakeSlurmJobNotFound(f"token:{token}")

            source = self._jobs[source_id]
            duplicate = FakeJob(
                job_id=str(self._next_job_id),
                slurm_state=str(source.slurm_state),
                submit_time=source.submit_time,
                start_time=source.start_time,
                end_time=source.end_time,
                exit_code=source.exit_code,
                reason="fake: duplicated token",
                comment=source.comment,
                created_at=source.created_at,
                token=token,
                state_history=list(source.state_history),
                terminal_at_wall=source.terminal_at_wall,
                start_at=source.start_at,
                exit_at=source.exit_at,
                scheduled_exit_code=source.scheduled_exit_code,
                virtual_time=source.virtual_time,
                manual_clock=True,
            )
            self._next_job_id += 1
            self._jobs[duplicate.job_id] = duplicate

            logger.warning(
                "[FakeSlurm] 人为制造重复 token：job_id=%s 与 job_id=%s 共享 token=%s",
                source_id,
                duplicate.job_id,
                token,
            )
            return duplicate.job_id

    # ------------------------------------------------------------------
    # 取消
    # ------------------------------------------------------------------

    def scancel(self, job_id: str) -> bool:
        """
        取消作业。

        已终结的作业不会被取消（返回 ``False``）；未知 job_id 也返回
        ``False``，与 ``scancel`` 的宽松语义一致。
        """
        with self._lock:
            job = self._jobs.get(str(job_id))
            if job is None:
                logger.warning("[FakeSlurm] scancel: job_id=%s 不存在", job_id)
                return False

            if SlurmState(job.slurm_state) in TERMINAL_SLURM_STATES:
                logger.warning(
                    "[FakeSlurm] scancel: job_id=%s 已终结（%s）",
                    job_id,
                    job.slurm_state,
                )
                return False

            self._transition_locked(job, SlurmState.CANCELLED)
            logger.info("[FakeSlurm] scancel: job_id=%s 已取消", job_id)
            return True

    # ------------------------------------------------------------------
    # 内部状态机
    # ------------------------------------------------------------------

    def _simulate_state_change(self, job: FakeJob) -> None:
        """
        墙钟模型：根据作业创建至今的真实时长自动推进状态。

        只处理旧的两步转换，保持与既有测试（T08）完全一致：

        * PENDING 超过 ``pending_to_running_sec`` -> RUNNING；
        * RUNNING 超过 ``running_to_completed_sec`` -> COMPLETED。

        ``manual_clock=True`` 的作业由 :meth:`advance_state_deterministic`
        控制，这里完全不动。
        """
        if job.manual_clock:
            return

        state = SlurmState(job.slurm_state)
        if state in TERMINAL_SLURM_STATES:
            return

        age = time.time() - job.created_at
        if state is SlurmState.PENDING:
            if age > self.pending_to_running_sec:
                self._enter_running_locked(job, timestamp=datetime.now(timezone.utc))
        elif state is SlurmState.RUNNING:
            if age > self.running_to_completed_sec:
                self._enter_terminal_locked(
                    job,
                    timestamp=datetime.now(timezone.utc),
                    exit_code=0,
                )

    def _enter_running_locked(
        self,
        job: FakeJob,
        timestamp: Optional[datetime] = None,
    ) -> None:
        """
        非终结 -> RUNNING。

        ``timestamp`` 为 None 时使用虚拟时钟（确定性模型）。
        """
        if timestamp is None:
            job.virtual_time = max(job.virtual_time, float(job.start_at))
            job.start_time = self._virtual_timestamp(job, job.virtual_time)
        else:
            job.start_time = timestamp.isoformat()

        job.reason = None
        self._transition_locked(job, SlurmState.RUNNING)

    def _enter_terminal_locked(
        self,
        job: FakeJob,
        timestamp: Optional[datetime] = None,
        exit_code: Optional[int] = None,
    ) -> None:
        """
        RUNNING -> COMPLETED/FAILED（由退出码决定）。

        ``timestamp``/``exit_code`` 为 None 时使用确定性模型的虚拟时间与
        ``job.scheduled_exit_code``。
        """
        code = job.scheduled_exit_code if exit_code is None else int(exit_code)
        job.exit_code = code

        if timestamp is None:
            exit_at = job.exit_at if job.exit_at is not None else job.virtual_time
            job.virtual_time = max(job.virtual_time, float(exit_at))
            job.end_time = self._virtual_timestamp(job, job.virtual_time)
        else:
            job.end_time = timestamp.isoformat()

        target = (
            SlurmState.COMPLETED if code == 0 else SlurmState.FAILED
        )
        job.reason = "Completed" if code == 0 else f"NonZeroExitCode:{code}"
        self._transition_locked(job, target)

    def _transition_locked(self, job: FakeJob, new_state: SlurmState) -> None:
        """记录一次状态转移（调用方必须持有锁）。"""
        value = SlurmState(new_state).value
        if job.slurm_state == value:
            return
        job.slurm_state = value
        job.state_history.append(value)
        if SlurmState(value) in TERMINAL_SLURM_STATES:
            job.terminal_at_wall = time.time()
        logger.debug(
            "[FakeSlurm] job_id=%s -> %s", job.job_id, value
        )

    @staticmethod
    def _virtual_timestamp(job: FakeJob, seconds: float) -> str:
        """
        把"提交后第 N 虚拟秒"渲染成 ISO-8601 时间戳。

        submit_time 一定是带时区的 ISO 字符串，因此得到的时间戳也是
        时区感知的 UTC。
        """
        try:
            base = datetime.fromisoformat(job.submit_time)
        except (TypeError, ValueError):
            base = datetime.now(timezone.utc)
        return (base + timedelta(seconds=max(0.0, float(seconds)))).isoformat()

    @staticmethod
    def _effective_token(job: FakeJob) -> Optional[str]:
        """
        解析作业的 attempt token。

        优先使用 ``job.token``；若作业是直接构造注入的（只填了
        ``comment``），则从 ``rl:<token>`` 中提取。
        """
        if job.token:
            return str(job.token)
        comment = job.comment
        if comment and comment.startswith("rl:"):
            return comment[3:]
        return None

    def _is_live_locked(self, job_id: str) -> bool:
        """作业是否仍在队列中且未终结（调用方必须持有锁）。"""
        job = self._jobs.get(job_id)
        if job is None:
            return False
        if job.job_id in self._vanished:
            return False
        return SlurmState(job.slurm_state) not in TERMINAL_SLURM_STATES

    def _visible_jobs_locked(self) -> List[FakeJob]:
        """
        返回 squeue 可见的作业（调用方必须持有锁）。

        ``disappearance_rate`` 用 job_id 做固定种子：同一作业的判定在
        多次查询间一致，测试结果不会抖动。
        """
        visible: List[FakeJob] = []
        for job in self._jobs.values():
            if job.job_id in self._vanished:
                continue
            if self.disappearance_rate > 0:
                if random.Random(job.job_id).random() < self.disappearance_rate:
                    self._vanished.add(job.job_id)
                    continue
            visible.append(job)
        return visible

    @staticmethod
    def _state_from_slurm(slurm_state: str) -> AttemptState:
        """把 Slurm 状态映射到 Ledger 的 :class:`AttemptState`。"""
        mapping = {
            "PENDING": AttemptState.QUEUED,
            "CONFIGURING": AttemptState.QUEUED,
            "RUNNING": AttemptState.RUNNING,
            "COMPLETING": AttemptState.RUNNING,
            "COMPLETED": AttemptState.COMPLETED_UNVALIDATED,
            "FAILED": AttemptState.FAILED,
            "TIMEOUT": AttemptState.TIMEOUT,
            "NODE_FAIL": AttemptState.NODE_FAIL,
            "OUT_OF_MEMORY": AttemptState.FAILED,
            "CANCELLED": AttemptState.CANCELLED,
            "NOT_FOUND": AttemptState.LOST,
        }
        return mapping.get(slurm_state, AttemptState.RUNNING)

    # ------------------------------------------------------------------
    # 测试辅助
    # ------------------------------------------------------------------

    def state_of(self, job_id: str) -> SlurmState:
        """返回作业当前状态（不存在则抛 :class:`FakeSlurmJobNotFound`）。"""
        with self._lock:
            job = self._jobs.get(str(job_id))
            if job is None:
                raise FakeSlurmJobNotFound(str(job_id))
            return SlurmState(job.slurm_state)

    def is_visible(self, job_id: str) -> bool:
        """作业当前是否仍出现在 squeue 中。"""
        with self._lock:
            return str(job_id) in self._jobs and str(job_id) not in self._vanished

    def job_ids(self) -> List[str]:
        """返回全部已知 job_id（含已消失的作业），按创建顺序。"""
        with self._lock:
            return list(self._jobs.keys())

    def _get_all_jobs(self) -> Dict[str, FakeJob]:
        """获取所有模拟作业（仅用于测试断言）。"""
        with self._lock:
            return dict(self._jobs)

    def _clear(self) -> None:
        """
        清空所有状态（用于测试重置）。

        回到"刚构造"的状态：作业、token 索引、消失集合、job_id 计数器
        全部重置。``sbatch_calls`` 也归零。
        """
        with self._lock:
            self._jobs.clear()
            self._token_to_job.clear()
            self._intent_to_job.clear()
            self._vanished.clear()
            self._next_job_id = 1000
            self.sbatch_calls = 0

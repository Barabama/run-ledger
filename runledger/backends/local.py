"""
LocalBackend: 本机 Slurm CLI 适配器（Windows / WSL / Linux）

本后端直接调用本机的 ``sbatch`` / ``squeue`` / ``scancel``，适用于：

* 在 429pro 登录节点等*有真实 Slurm* 的 Linux 主机上运行；
* 在 Windows 上通过 WSL 运行（Slurm CLI 必须在 ``PATH`` 中）；
* 作为 SSH helper 内部逻辑的原型（helper 也可直接复用本类）。

原生 Windows 上必须存在**可原生执行**的 Slurm 客户端（真实安装的
``.exe``）；只提供 ``.bat`` / ``.cmd`` 包装器的情形会被判为不可用——本后端
不会借 ``cmd.exe`` 重新解释参数（那会展开 ``%NAME%``、在 ``|`` 处拆参数）。

Windows 本机通常没有 Slurm；此时 :attr:`LocalBackend.available` 为
``False``，所有 Slurm 操作会抛出明确分类的异常，而不是静默返回空结果。
这一点对 ``reconcile_by_token`` 尤其重要：**查询失败 ≠ 没有匹配的作业**，
前者必须向上传播，后者才代表 ``matched=0``。

错误分类
--------
* :class:`SlurmNotAvailableError` —— 可执行文件不在 ``PATH``（FileNotFoundError）；
* :class:`UnsupportedClientError` —— 解析到不可原生执行的包装器（Windows
  ``.bat`` / ``.cmd``）；命令未启动；
* :class:`SlurmTimeoutError` —— 子进程超时被终止（``subprocess.TimeoutExpired``）；
* :class:`SlurmCommandError` —— 命令正常结束但返回码非零；
* :class:`SlurmParseError` —— 命令成功但输出无法解析。

执行约定：所有客户端都以 **参数数组 + ``shell=False``** 直接 exec，绝不经过
shell，因此 ``|``、空格、``%NAME%`` 都不会被任何 shell 重新解释。Windows 上
PATH 只有 ``.bat`` 包装器的情形会被判为不可用，而不是退回 ``cmd.exe``。

``sbatch`` 的三种结局按 :mod:`runledger.errors` 的约定映射：

* 成功 → 返回 job_id；
* 明确拒绝（非零退出码 / 可执行文件不存在）→ :class:`SbatchRejected`；
* 结果未知（超时、被信号终止、输出不可解析）→ :class:`SbatchOutcomeUnknown`，
  调用方必须按 attempt token 对账，禁止自动重提。
"""

from __future__ import annotations

import getpass
import logging
import os
import re
import shutil
import subprocess
from typing import Dict, List, Optional

from ..errors import SbatchOutcomeUnknown, SbatchRejected
from ..models import AttemptState, JobRecord, ReconciliationResult

logger = logging.getLogger(__name__)

# squeue 的机器可读格式：job id | state | comment。
# 使用 "|" 作为分隔符；comment 由用户写入，可能自身包含 "|"，
# 因此解析时用 split("|", 2) 保留剩余部分。
QUEUE_FORMAT = "%i|%T|%k"

# Slurm 对空字段有时打印 "(null)" / "N/A"。
_NULL_COMMENTS = frozenset({"", "(null)", "n/a", "na", "none", "null", "-"})

# --parsable 输出：job_id 或 job_id;cluster（数组作业可能带 _<idx>）。
_JOB_ID_RE = re.compile(r"^[0-9]+(?:[._][0-9]+)?$")

# scancel 只接受纯 job id，防止 "-j" 之类被当成命令行选项。
_SCANCEL_ID_RE = _JOB_ID_RE


class LocalSlurmError(RuntimeError):
    """本机 Slurm 调用失败的基类。"""


class SlurmNotAvailableError(LocalSlurmError):
    """Slurm 可执行文件不存在（不在 PATH 中）。"""


class SlurmTimeoutError(LocalSlurmError):
    """Slurm 子进程超时。"""


class SlurmCommandError(LocalSlurmError):
    """Slurm 命令正常结束但返回码非零。"""

    def __init__(self, message: str, returncode: Optional[int] = None):
        super().__init__(message)
        self.message = message
        self.returncode = returncode


class SlurmParseError(LocalSlurmError):
    """Slurm 命令成功但输出无法按预期格式解析。"""


class UnsupportedClientError(SlurmNotAvailableError):
    """解析到的客户端不是可原生执行的文件（如 Windows ``.bat`` 包装器）。

    本后端只支持以 ``shell=False`` 直接 exec 的原生客户端。Windows 上若
    ``PATH`` 只提供 ``.bat`` / ``.cmd`` 包装器，就拒绝执行，而不是让
    ``cmd.exe`` 重新解释参数（后者会展开 ``%NAME%``、拆开 ``|``）。
    """


def _is_supported_client(path: str) -> bool:
    """该路径是否可以不经 shell 直接执行。

    POSIX 上任何可执行文件都可以；Windows 上 ``.bat`` / ``.cmd`` 必须经
    ``cmd.exe``，因此不在支持范围内（真实 Slurm 客户端是 ``.exe``）。
    """
    if os.name == "nt":
        return not path.lower().endswith((".bat", ".cmd"))
    return True


class LocalBackend:
    """本机 Slurm CLI 后端。

    构造时只做 ``PATH`` 探测（不执行任何子进程），因此即使机器上没有
    Slurm 也可以安全实例化；真正调用时才抛出 :class:`SlurmNotAvailableError`
    （``sbatch`` 例外：会映射为 :class:`SbatchRejected`，因为进程根本没有启动，
    作业确定没有入队）。
    """

    SLURM_TOOLS = ("sbatch", "squeue", "scancel", "sinfo")

    def __init__(
        self,
        timeout_sec: float = 10,
        sbatch_timeout_sec: float = 120,
        user: Optional[str] = None,
    ):
        """
        Args:
            timeout_sec: 查询类命令（squeue / scancel / sinfo）的超时秒数。
            sbatch_timeout_sec: sbatch 的超时秒数（排队高峰时可能较慢）。
            user: squeue 只查询该用户的作业；``None`` 时取当前登录用户，
                取不到则不加 ``--user`` 过滤（Slurm 对他人作业隐藏 comment，
                不按用户过滤会让 token 对账看不到 comment）。
        """
        self.timeout_sec = timeout_sec
        self.sbatch_timeout_sec = sbatch_timeout_sec

        if user is None:
            try:
                user = getpass.getuser()
            except Exception:  # pragma: no cover - 极端环境
                user = None
        self.user = user or None

        self._paths: Dict[str, Optional[str]] = {}
        self._unsupported: Dict[str, str] = {}
        self.available: bool = False
        self.detect()

    # ------------------------------------------------------------------
    # 可用性探测
    # ------------------------------------------------------------------

    def detect(self) -> bool:
        """重新探测 ``PATH`` 中的 Slurm 工具并更新 :attr:`available`。

        ``available`` 以 ``sinfo`` 与 ``sbatch`` 是否在 ``PATH`` 中为准（这是
        “本机安装了 Slurm 客户端”的最小判据）。``squeue`` / ``scancel`` 在
        执行各自操作时由 :meth:`_require` 单独校验，缺失时对应调用会抛出
        :class:`SlurmNotAvailableError`，不会被误当成“空队列”。

        探测与执行对“支持的客户端”的判断一致：解析到 Windows ``.bat`` /
        ``.cmd`` 包装器时，该工具视为不可用（见 :func:`_is_supported_client`），
        这样 :attr:`available`、:meth:`missing_tools` 与实际能否执行不会矛盾。
        """
        self._paths = {tool: shutil.which(tool) for tool in self.SLURM_TOOLS}
        self._unsupported = {
            tool: path
            for tool, path in self._paths.items()
            if path and not _is_supported_client(path)
        }
        self.available = bool(self._paths.get("sinfo")) and bool(
            self._paths.get("sbatch")
        ) and not ({"sinfo", "sbatch"} & set(self._unsupported))

        if self.available:
            logger.info(
                "本机 Slurm 可用：sbatch=%s squeue=%s scancel=%s sinfo=%s",
                self._paths.get("sbatch"),
                self._paths.get("squeue"),
                self._paths.get("scancel"),
                self._paths.get("sinfo"),
            )
        else:
            missing = self.missing_tools()
            logger.warning(
                "本机 Slurm 不可用（PATH 中缺少或不支持：%s）；LocalBackend 的 "
                "Slurm 调用会失败。若需远程集群请使用 SSHBackend。",
                ", ".join(missing),
            )
        return self.available

    def missing_tools(self) -> List[str]:
        """返回 ``PATH`` 中缺失或不受支持的 Slurm 工具名（用于诊断/提示）。"""
        return [
            tool
            for tool in self.SLURM_TOOLS
            if not self._paths.get(tool) or tool in getattr(self, "_unsupported", {})
        ]

    def _check_slurm_available(self) -> bool:
        """向后兼容的别名：重新探测并返回可用性。"""
        return self.detect()

    def _require(self, tool: str) -> str:
        """确认 ``tool`` 存在且是可原生执行的客户端，返回其绝对路径。"""
        path = self._resolve(tool, refresh=False)
        if not path:
            # 每次调用前重新探测一次，避免用户中途修改 PATH。
            self.detect()
            path = self._resolve(tool, refresh=False)
        if not path:
            raise SlurmNotAvailableError(f"{tool} 不在 PATH 中（本机 Slurm 不可用）")
        if not _is_supported_client(path):
            raise UnsupportedClientError(
                f"{tool} 解析到 {path}，这是 .bat/.cmd 包装器；本后端只支持可"
                "直接 exec 的原生客户端（真实 Slurm 客户端为 .exe）"
            )
        return path

    def _resolve(self, tool: str, refresh: bool = True) -> Optional[str]:
        """返回 ``tool`` 在 ``PATH`` 中的绝对路径（找不到时返回 None）。"""
        path = self._paths.get(tool)
        if path is None and refresh:
            path = shutil.which(tool)
            if path:
                self._paths[tool] = path
        return path

    def slurm_version(self) -> Optional[str]:
        """返回 ``sinfo --version`` 的输出（如 ``slurm 23.11.4``），失败返回 None。"""
        if not self._paths.get("sinfo"):
            self.detect()
        if not self._paths.get("sinfo"):
            return None
        try:
            result = self._run(
                ["sinfo", "--version"], timeout=min(self.timeout_sec, 5)
            )
        except LocalSlurmError:
            return None
        if result.returncode != 0:
            return None
        text = (result.stdout or result.stderr or "").strip()
        return text or None

    # ------------------------------------------------------------------
    # 子进程执行
    # ------------------------------------------------------------------

    def _run(self, args: List[str], timeout: float) -> subprocess.CompletedProcess:
        """以 ``shell=False`` 直接 exec Slurm 客户端，并做统一的错误分类。

        ``args[0]`` 必须是经 :meth:`_require` / :meth:`_resolve` 校验过的绝对
        路径；这里只做一次解析兜底，解析不到或不支持就抛错，绝不退回裸名字
        交给 ``CreateProcess`` 去搜索——那可能选中一个无法以 ``shell=False``
        执行的 ``.cmd`` 包装器。参数始终以 **列表** 传给 ``Popen``，不经 shell，
        因此 ``|``、空格、``%NAME%`` 都不会被任何 shell 重新解释。

        不支持的客户端（Windows ``.bat`` / ``.cmd``）由 :meth:`_require`
        提前拒绝，不会到这里。

        超时时必须杀掉**整棵进程树**：客户端若自行派生子进程（例如把作业
        转交给常驻守护进程），只杀直接子进程会留下持有管道句柄的孙进程，
        ``communicate`` 会一直阻塞到它自然退出。

        Raises:
            SlurmNotAvailableError: 可执行文件不存在。
            SlurmTimeoutError: 超时。
            LocalSlurmError: 其他无法启动的情况。
        """
        resolved = self._resolve(args[0])
        if not resolved:
            raise SlurmNotAvailableError(f"{args[0]} 不在 PATH 中（本机 Slurm 不可用）")
        if not _is_supported_client(resolved):
            raise UnsupportedClientError(
                f"{args[0]} 解析到 {resolved}（.bat/.cmd 包装器），不能用 shell=False 执行"
            )
        argv = [resolved] + list(args[1:])

        popen_kwargs: Dict[str, object] = {}
        if os.name == "nt":
            # 独立进程组，便于超时后按组终止。
            popen_kwargs["creationflags"] = getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
        else:
            popen_kwargs["start_new_session"] = True

        try:
            proc = subprocess.Popen(
                argv,
                shell=False,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                **popen_kwargs,
            )
        except FileNotFoundError as exc:
            raise SlurmNotAvailableError(
                f"{args[0]} 不可用（不在 PATH 中）：{exc}"
            ) from exc
        except OSError as exc:  # pragma: no cover - 权限/资源等罕见错误
            raise LocalSlurmError(f"{args[0]} 启动失败：{exc}") from exc

        try:
            stdout, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            self._kill_tree(proc)
            try:
                stdout, stderr = proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:  # pragma: no cover - 无法回收
                stdout, stderr = "", ""
            raise SlurmTimeoutError(
                f"{args[0]} 超时（{timeout}s 内未返回）"
            ) from exc

        return subprocess.CompletedProcess(
            args=argv, returncode=proc.returncode, stdout=stdout, stderr=stderr
        )

    @staticmethod
    def _kill_tree(proc: "subprocess.Popen[str]") -> None:
        """终止子进程及其全部后代，吞掉一切“已退出”类错误。"""
        if proc.poll() is not None:
            return
        if os.name == "nt":
            try:
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                    capture_output=True,
                    timeout=10,
                )
            except (OSError, subprocess.SubprocessError):  # pragma: no cover
                pass
        else:
            import signal

            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except OSError:
                pass
        try:
            proc.kill()
        except OSError:  # pragma: no cover - 已经退出
            pass

    # ------------------------------------------------------------------
    # sbatch
    # ------------------------------------------------------------------

    def sbatch(
        self,
        script_path: str,
        attempt_token: Optional[str] = None,
        *,
        export_vars: Optional[Dict[str, str]] = None,
    ) -> Optional[str]:
        """提交 Slurm 脚本。

        Args:
            script_path: 提交的 job script 路径。
            attempt_token: 提交 token，写入 ``--comment rl:<token>``，
                供 :meth:`reconcile_by_token` 对账。

        Returns:
            成功时返回 job_id 字符串。

        Raises:
            SbatchRejected: Slurm 明确拒绝（进程正常退出且返回码 > 0，
                或可执行文件根本不存在）——作业确定没有入队。
            SbatchOutcomeUnknown: 超时、被信号终止或输出无法解析——作业
                可能已被接受，调用方必须按 token 对账，禁止自动重提。
        """
        if not script_path:
            # 本地参数错误，进程未启动 → 确定未提交。
            raise SbatchRejected("script_path 不能为空", returncode=None)

        try:
            self._require("sbatch")
        except SlurmNotAvailableError as exc:
            # 可执行文件不存在：sbatch 没有启动，作业确定没有入队。
            raise SbatchRejected(str(exc), returncode=127) from exc

        cmd = ["sbatch", "--parsable"]
        if attempt_token:
            cmd.extend(["--comment", f"rl:{attempt_token}"])
        if export_vars:
            safe_exports = []
            for k, v in export_vars.items():
                if not str(k).replace("_", "a").isalnum() or str(k)[0].isdigit():
                    raise ValueError(f"非法环境变量名: {k!r}")
                vs = str(v)
                if any(ch in vs for ch in (",", "\n", "\r", "\x00")):
                    raise ValueError(f"环境变量 {k} 的值不能含逗号或换行")
                safe_exports.append(f"{k}={vs}")
            cmd.extend(["--export", ",".join(safe_exports)])
        if script_path.startswith("-"):
            # 以 "-" 开头的路径不能被当作 sbatch 选项；用 "--" 结束选项解析。
            cmd.append("--")
        cmd.append(script_path)

        try:
            result = self._run(cmd, timeout=self.sbatch_timeout_sec)
        except SlurmTimeoutError as exc:
            logger.error("sbatch 超时（%.0fs）", self.sbatch_timeout_sec)
            raise SbatchOutcomeUnknown(str(exc)) from exc
        except SlurmNotAvailableError as exc:
            # 可执行文件不存在，或解析到不支持的 .bat/.cmd 包装器：
            # 进程根本没有启动 → 作业确定没有入队。
            raise SbatchRejected(str(exc), returncode=127) from exc
        except LocalSlurmError as exc:
            raise SbatchOutcomeUnknown(str(exc)) from exc

        if result.returncode < 0:
            # 被信号终止：可能已入队，结果未知。
            raise SbatchOutcomeUnknown(
                f"sbatch 被信号终止（returncode={result.returncode}）"
            )

        if result.returncode > 0:
            # 进程正常退出且报错：Slurm 明确拒绝。
            message = (result.stderr or result.stdout or "").strip()
            message = message.splitlines()[0] if message else "sbatch 被拒绝"
            logger.error(
                "sbatch 被拒绝（returncode=%s）：%s", result.returncode, message
            )
            raise SbatchRejected(message, returncode=result.returncode)

        stdout = (result.stdout or "").strip()
        job_id = stdout.split(";", 1)[0].strip() if stdout else ""
        if not _JOB_ID_RE.match(job_id):
            # 退出码 0 但输出不可解析：作业可能已被接受。
            raise SbatchOutcomeUnknown(
                f"sbatch 退出码 0 但输出无法解析为 job_id：{result.stdout!r}"
            )

        logger.info("作业已提交：job_id=%s token=%s", job_id, attempt_token)
        return job_id

    # ------------------------------------------------------------------
    # squeue
    # ------------------------------------------------------------------

    def squeue(self) -> List[JobRecord]:
        """查询当前用户队列中的作业。

        Returns:
            :class:`JobRecord` 列表；没有作业时返回空列表。

        Raises:
            LocalSlurmError 子类: 探测失败、超时、非零退出码或输出无法解析。
                调用方必须区分“查询失败”和“没有作业”。
        """
        self._require("squeue")

        cmd = ["squeue", "--noheader", "--format", QUEUE_FORMAT]
        if self.user:
            cmd.append(f"--user={self.user}")

        try:
            result = self._run(cmd, timeout=self.timeout_sec)
        except LocalSlurmError as exc:
            logger.error("squeue 调用失败：%s", exc)
            raise

        if result.returncode != 0:
            stderr = (result.stderr or "").strip()
            raise SlurmCommandError(
                f"squeue 失败（returncode={result.returncode}）：{stderr or '无错误输出'}",
                returncode=result.returncode,
            )

        return self._parse_squeue(result.stdout or "")

    @staticmethod
    def _parse_squeue(stdout: str) -> List[JobRecord]:
        """解析 ``%i|%T|%k`` 输出为 :class:`JobRecord` 列表。

        任一非空行无法解析都会抛出 :class:`SlurmParseError`，避免把
        “解析不了”误当成“没有作业”（后者会让对账得出错误的 matched=0）。
        """
        records: List[JobRecord] = []
        bad_lines: List[str] = []

        for lineno, raw_line in enumerate(stdout.splitlines(), start=1):
            line = raw_line.strip()
            if not line:
                continue

            parts = line.split("|", 2)
            if len(parts) != 3:
                bad_lines.append(f"line {lineno}: {raw_line!r}")
                continue

            job_id, slurm_state, raw_comment = (part.strip() for part in parts)
            if not job_id or not slurm_state:
                bad_lines.append(f"line {lineno}: {raw_line!r}")
                continue

            comment = raw_comment if raw_comment.lower() not in _NULL_COMMENTS else None
            records.append(
                JobRecord(
                    job_id=job_id,
                    slurm_state=slurm_state,
                    comment=comment or None,
                )
            )

        if bad_lines:
            raise SlurmParseError(
                "squeue 输出无法解析（期望格式 %i|%T|%k）："
                + "; ".join(bad_lines)
            )

        logger.debug("squeue 解析到 %d 个作业", len(records))
        return records

    # ------------------------------------------------------------------
    # token 查询与对账
    # ------------------------------------------------------------------

    @staticmethod
    def _comment_has_token(comment: Optional[str], attempt_token: str) -> bool:
        """判断 comment 中是否存在**完整**的 ``rl:<token>`` 字段。

        ``--comment`` 本身是用户可写字段，可能包含多个以空白分隔的字段
        （例如 ``rl:<user> rl:<token>``）。这里按空白切分后逐字段**精确比较**
        ``rl:<token>``，而不是做子串/前缀匹配：``rl:abc`` 不会命中
        ``rl:abcdef``，``rl:abc`` 也不会命中 ``rl:abc.other``。
        """
        token = str(attempt_token).strip()
        if not comment or not token:
            return False
        expected = f"rl:{token}"
        return any(field == expected for field in comment.split())

    def squeue_by_token(self, attempt_token: str) -> List[JobRecord]:
        """返回 comment 中携带 ``rl:<attempt_token>`` 的作业。

        Raises:
            同 :meth:`squeue`：查询失败会向上传播，不会返回空列表。
        """
        token = str(attempt_token)
        matches = [
            job for job in self.squeue() if self._comment_has_token(job.comment, token)
        ]
        logger.debug("squeue_by_token=%s 匹配 %d 个作业", token, len(matches))
        return matches

    def reconcile_by_token(self, attempt_token: str) -> ReconciliationResult:
        """按 attempt token 对账 Slurm 队列。

        约定（与 ``FakeSlurmBackend`` 一致）：

        * ``matched == 0`` —— 队列中没有该 token；作业可能已完成并超过
          ``MinJobAge``，也可能从未提交，``new_state=SUBMISSION_UNKNOWN``；
        * ``matched == 1`` —— 唯一匹配，返回 ``job_id`` 与映射后的状态；
        * ``matched > 1`` —— 多匹配冲突，``new_state=NEEDS_RECONCILE``。

        查询本身失败时抛出 :class:`LocalSlurmError`，**不会**伪装成
        ``matched=0``。
        """
        token = str(attempt_token)
        matches = self.squeue_by_token(token)

        if not matches:
            return ReconciliationResult(
                matched=0,
                job_id=None,
                job_ids=[],
                new_state=AttemptState.SUBMISSION_UNKNOWN,
                message=(
                    "未在 squeue 中找到匹配的 token（可能已完成、超过 "
                    "MinJobAge 被清理，或从未提交）"
                ),
            )

        if len(matches) == 1:
            job = matches[0]
            new_state = self._state_from_slurm(job.slurm_state)
            logger.info(
                "对账命中：job_id=%s state=%s token=%s",
                job.job_id,
                job.slurm_state,
                token,
            )
            return ReconciliationResult(
                matched=1,
                job_id=job.job_id,
                job_ids=[job.job_id],
                new_state=new_state,
                message=f"找到 Job {job.job_id}，状态 {job.slurm_state}",
            )

        job_ids = [job.job_id for job in matches]
        logger.warning(
            "对账多匹配（token=%s）：%s，需人工介入", token, ", ".join(job_ids)
        )
        return ReconciliationResult(
            matched=len(matches),
            job_id=None,
            job_ids=job_ids,
            new_state=AttemptState.NEEDS_RECONCILE,
            message=f"多匹配冲突：找到 {len(matches)} 个 Job（{', '.join(job_ids)}），需手动介入",
        )

    # ------------------------------------------------------------------
    # scancel
    # ------------------------------------------------------------------

    def scancel(self, job_id: str) -> bool:
        """取消作业。

        Returns:
            ``True`` 当且仅当 ``scancel`` 退出码为 0。任何异常、超时或
            非零退出码都返回 ``False``（作业可能已经结束，或者不存在）。
        """
        if not job_id:
            logger.warning("scancel: job_id 为空")
            return False
        if not _SCANCEL_ID_RE.match(str(job_id).strip()):
            # 拒绝 "-j"、"123 456" 等非 job id，避免被 scancel 当成选项/多目标。
            logger.warning("scancel: 非法 job_id %r", job_id)
            return False
        job_id = str(job_id).strip()

        try:
            self._require("scancel")
        except SlurmNotAvailableError as exc:
            logger.error("scancel 不可用：%s", exc)
            return False

        cmd = ["scancel", str(job_id)]
        try:
            result = self._run(cmd, timeout=self.timeout_sec)
        except LocalSlurmError as exc:
            logger.error("scancel 失败（job_id=%s）：%s", job_id, exc)
            return False

        if result.returncode != 0:
            logger.error(
                "scancel 被拒绝（job_id=%s, returncode=%s）：%s",
                job_id,
                result.returncode,
                (result.stderr or "").strip(),
            )
            return False

        logger.info("作业已取消：job_id=%s", job_id)
        return True

    # ------------------------------------------------------------------
    # 状态映射
    # ------------------------------------------------------------------

    @staticmethod
    def _state_from_slurm(slurm_state: str) -> AttemptState:
        """把原始 Slurm 状态字符串映射为 :class:`AttemptState`。

        不改变大小写语义：Slurm 打印大写状态（``PENDING``、``RUNNING`` …），
        未知状态回退到 ``RUNNING``（作业显然存在于队列中，只是状态字符串
        不认识，不应被误判为终态）。
        """
        key = (slurm_state or "").strip().upper()

        state_map = {
            # --- 排队 ---
            "PENDING": AttemptState.QUEUED,
            "CONFIGURING": AttemptState.QUEUED,
            "REQUEUED": AttemptState.QUEUED,
            "REQUEUE_HOLD": AttemptState.QUEUED,
            "RESV_DEL_HOLD": AttemptState.QUEUED,
            # --- 运行 ---
            "RUNNING": AttemptState.RUNNING,
            "COMPLETING": AttemptState.RUNNING,
            "STAGE_OUT": AttemptState.RUNNING,
            "RESIZING": AttemptState.RUNNING,
            "SUSPENDED": AttemptState.RUNNING,
            "SIGNALING": AttemptState.RUNNING,
            # --- 正常结束（尚未验收产物） ---
            "COMPLETED": AttemptState.COMPLETED_UNVALIDATED,
            # --- 失败 ---
            "FAILED": AttemptState.FAILED,
            "OUT_OF_MEMORY": AttemptState.FAILED,
            "SPECIAL_EXIT": AttemptState.FAILED,
            # --- 超时 ---
            "TIMEOUT": AttemptState.TIMEOUT,
            "DEADLINE": AttemptState.TIMEOUT,
            # --- 节点故障 ---
            "NODE_FAIL": AttemptState.NODE_FAIL,
            "BOOT_FAIL": AttemptState.NODE_FAIL,
            # --- 取消 / 抢占 ---
            "CANCELLED": AttemptState.CANCELLED,
            "PREEMPTED": AttemptState.CANCELLED,
            "REVOKED": AttemptState.CANCELLED,
        }

        return state_map.get(key, AttemptState.RUNNING)


__all__ = [
    "LocalBackend",
    "LocalSlurmError",
    "SlurmNotAvailableError",
    "SlurmTimeoutError",
    "SlurmCommandError",
    "SlurmParseError",
    "UnsupportedClientError",
]

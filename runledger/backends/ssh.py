"""
SSHBackend: 通过 SSH 调用远端 Slurm 集群上的 ``runledger-helper``.

传输协议
--------
客户端把**一个** JSON 对象写到 ssh 的 stdin（一行，换行结尾），helper 从
stdin 读取，把**一个** JSON 对象写回 stdout，日志写 stderr::

    ssh -o BatchMode=yes -p 22 <host> "python3 -m runledger.helper"

请求（action 风格，本模块默认）::

    {
        "action": "submit" | "reconcile" | "squeue" | "state" | "cancel",
        "token": "<attempt token>",      # submit / reconcile / squeue
        "script": "<job script 内容>",    # submit（也接受 script_path）
        "attempt_id": "<uuid>",          # state
        "job_id": "<slurm id>",          # cancel
        "ledger_path": "<helper 账本>"    # 可选
    }

helper 也兼容旧式 ``{"command": ..., "params": {...}}`` 请求。

响应（扁平，同时保留 ``result`` 便于旧客户端）::

    {"success": true, "job_id": "1234", "state": "queued",
     "matched": 1, "jobs": [...], "attempt_id": "...", "message": "..."}

错误::

    {"success": false, "error": "...", "error_kind": "rejected"|"unknown"}

失败语义
--------
* helper 明确返回 ``error_kind == "rejected"``：Slurm 拒绝了作业，**没有**
  入队。
* SSH 超时 / 连接中断 / 响应无法解析 / helper 结果未知：作业**可能**已被
  接受，调用方必须按 token 对账，禁止自动重提。
* 查询类方法（``reconcile`` / ``squeue_by_token`` / ``get_attempt_state``）
  在传输失败时抛出 :class:`SSHBackendError`，绝不把"查询失败"伪装成
  "0 个匹配"。
"""

from __future__ import annotations

import os

import json
import logging
import subprocess
import uuid
from typing import Any, Dict, List, Mapping, Optional

from ..errors import SbatchRejected, SbatchOutcomeUnknown
from ..models import (
    AttemptState,
    JobRecord,
    ReconciliationResult,
    SubmissionResult,
)

logger = logging.getLogger(__name__)

DEFAULT_HELPER_COMMAND = "python3 -m runledger.helper"

# helper 和客户端用同样的规则由 token 推导 attempt_id，便于 helper 结果丢失
# 时客户端仍能构造 SubmissionResult。
_ATTEMPT_ID_NAMESPACE = uuid.NAMESPACE_URL


def attempt_id_for_token(attempt_token: Any) -> uuid.UUID:
    """由 attempt token 确定性地推导 attempt_id（uuid5）。"""
    return uuid.uuid5(
        _ATTEMPT_ID_NAMESPACE, f"runledger:attempt:{str(attempt_token).strip()}"
    )


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class SSHBackendError(RuntimeError):
    """SSH 传输层或 helper 协议错误。"""


class SSHTimeoutError(SSHBackendError, TimeoutError):
    """SSH 调用超时（作业是否被接受未知）。"""


class SSHConnectionError(SSHBackendError):
    """SSH 无法连接（认证失败、网络不可达、ssh 可执行文件缺失）。"""


class SSHProtocolError(SSHBackendError):
    """helper 的 stdout 不是预期的 JSON 响应。"""


class HelperError(SSHBackendError):
    """
    helper 正常返回了 ``success=false``。

    ``error_kind`` 为 ``"rejected"``（确定未入队）或 ``"unknown"``（结果
    未知）；``response`` 保留完整响应，便于提取 attempt_id / state。
    """

    def __init__(
        self,
        message: str,
        error_kind: Optional[str] = None,
        response: Optional[Mapping[str, Any]] = None,
    ):
        super().__init__(message)
        self.error_kind = error_kind
        self.response: Dict[str, Any] = dict(response or {})


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _validate_ssh_atom(value: Any, label: str) -> str:
    """Reject values that could be parsed as ssh options or break argv."""
    text = str(value)
    if not text or text.startswith("-") or any(c.isspace() for c in text):
        raise ValueError(f"非法的 {label}: {value!r}")
    return text


def _token_uuid(attempt_token: Any) -> uuid.UUID:
    """Coerce an attempt token to :class:`uuid.UUID`."""
    if isinstance(attempt_token, uuid.UUID):
        return attempt_token
    try:
        return uuid.UUID(str(attempt_token).strip())
    except (ValueError, AttributeError, TypeError):
        raise ValueError(
            f"attempt_token 必须是 UUID 字符串，实际为 {attempt_token!r}"
        ) from None


def _uuid_or_default(value: Any, default: uuid.UUID) -> uuid.UUID:
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return uuid.UUID(value.strip())
        except ValueError:
            pass
    return default


def _state_value(value: Any, default: Optional[AttemptState]) -> Optional[AttemptState]:
    """Coerce a helper state (name or value) to AttemptState; fall back."""
    if value is None:
        return default
    try:
        return AttemptState(value)
    except ValueError:
        logger.warning("helper 返回了未知状态 %r，使用 %r", value, default)
        return default


def _job_record(data: Any) -> JobRecord:
    """Build a JobRecord from a helper job dict, ignoring unknown keys."""
    if not isinstance(data, Mapping):
        raise SSHProtocolError(f"helper 返回的 job 不是对象: {data!r}")
    allowed = (
        "job_id",
        "slurm_state",
        "submit_time",
        "start_time",
        "end_time",
        "exit_code",
        "reason",
        "comment",
        "last_updated",
        "attempt_id",
        "name",
        "partition",
        "user",
        "nodes",
    )
    fields = {key: data[key] for key in allowed if key in data}
    try:
        return JobRecord(**fields)
    except (TypeError, ValueError) as exc:
        raise SSHProtocolError(f"helper 返回的 job 无法解析: {exc}") from exc


def _job_records(response: Mapping[str, Any]) -> List[JobRecord]:
    jobs = response.get("jobs") or []
    if not isinstance(jobs, list):
        raise SSHProtocolError(f"helper 的 jobs 不是列表: {jobs!r}")
    return [_job_record(job) for job in jobs]


# ---------------------------------------------------------------------------
# SSHBackend
# ---------------------------------------------------------------------------


class SSHBackend:
    """
    通过 SSH 访问远端 ``runledger-helper`` 的 Slurm 后端。

    Args:
        host: 远端主机名（也接受 ``ssh_config`` 别名，见下）。
        user: 远端用户名；``None`` 时使用 ssh 配置中的默认用户。
        port: SSH 端口（默认 22）。
        batch_mode: 是否强制 ``-o BatchMode=yes``（默认 True，禁止密码交互）。
        timeout_sec: 普通 RPC（reconcile/squeue/state）超时。
        submit_timeout_sec: submit 的超时，应大于 helper 内部 sbatch 超时。
        connect_timeout_sec: ``ConnectTimeout``。
        ssh_key: 私钥路径（可选）。
        helper_command: 远端执行的 helper 命令（受信的配置，不是用户输入）。
        ledger_path: 远端 helper 账本路径（可选；由 helper 决定默认值）。
        ssh_config: ssh 别名字符串，或包含 ``host``/``user``/``port``/
            ``batch_mode``/``alias`` 的映射。显式关键字参数优先。
    """

    def __init__(
        self,
        host: Optional[str] = None,
        user: Optional[str] = None,
        port: Optional[int] = None,
        batch_mode: Optional[bool] = None,
        timeout_sec: int = 30,
        submit_timeout_sec: int = 180,
        connect_timeout_sec: int = 10,
        ssh_key: Optional[str] = None,
        helper_command: str = DEFAULT_HELPER_COMMAND,
        ledger_path: Optional[str] = None,
        ssh_config: Any = None,
        strict_host_key: bool = False,
    ):
        config: Dict[str, Any] = {}
        alias: Optional[str] = None
        if ssh_config is not None:
            if isinstance(ssh_config, Mapping):
                config = dict(ssh_config)
            elif isinstance(ssh_config, str):
                alias = ssh_config
            else:
                raise TypeError(
                    "ssh_config 必须是 ssh 别名或配置映射，"
                    f"实际为 {type(ssh_config).__name__}"
                )

        resolved_host = host if host is not None else config.get("host")
        alias = alias if alias is not None else config.get("alias")
        if resolved_host is None and alias is None:
            raise ValueError("SSHBackend 需要 host 或 ssh_config 别名")

        resolved_user = user if user is not None else config.get("user")
        port_explicit = port is not None or "port" in config
        resolved_port = port if port is not None else config.get("port", 22)
        resolved_batch = (
            batch_mode
            if batch_mode is not None
            else config.get("batch_mode", True)
        )

        if resolved_host is not None:
            _validate_ssh_atom(resolved_host, "host")
        if resolved_user is not None:
            _validate_ssh_atom(resolved_user, "user")
        if alias is not None:
            _validate_ssh_atom(alias, "ssh 别名")
        try:
            resolved_port = int(resolved_port)
        except (TypeError, ValueError):
            raise ValueError(f"非法端口: {resolved_port!r}") from None
        if not 1 <= resolved_port <= 65535:
            raise ValueError(f"端口超出范围: {resolved_port}")

        self.host = str(resolved_host) if resolved_host is not None else None
        self.user = str(resolved_user) if resolved_user is not None else None
        self.port = resolved_port
        # 使用 ssh 别名且未显式指定端口时，不要把 -p 22 传进去（会覆盖别名配置）
        self._port_explicit = port_explicit
        self.batch_mode = bool(resolved_batch)
        self.strict_host_key = bool(strict_host_key)
        self.timeout_sec = int(timeout_sec)
        self.submit_timeout_sec = int(submit_timeout_sec)
        self.connect_timeout_sec = int(connect_timeout_sec)
        resolved_key = ssh_key if ssh_key is not None else config.get("ssh_key") or config.get("identity_file")
        self.ssh_key = os.path.normpath(os.path.expanduser(str(resolved_key))) if resolved_key else None
        self.helper_command = helper_command
        self.ledger_path = ledger_path

        if alias is not None:
            self.ssh_target = alias
        elif self.user:
            self.ssh_target = f"{self.user}@{self.host}"
        else:
            self.ssh_target = str(self.host)

    # -- transport ---------------------------------------------------------

    def _build_ssh_cmd(self) -> List[str]:
        """Build the ssh command line used for every RPC."""
        cmd = [
            "ssh",
            "-o", f"BatchMode={'yes' if self.batch_mode else 'no'}",
            "-o", f"ConnectTimeout={self.connect_timeout_sec}",
            "-o", "StrictHostKeyChecking=yes" if self.strict_host_key else "StrictHostKeyChecking=accept-new",
        ]
        if self._port_explicit:
            # 显式端口才传 -p；否则让 ssh 别名/ssh_config 决定
            cmd.extend(["-p", str(self.port)])
        if self.ssh_key:
            cmd.extend(["-o", "IdentitiesOnly=yes"])
            cmd.extend(["-i", self.ssh_key])
        # ssh 在 target 之后的所有参数会拼成远端 shell 命令
        cmd.append(self.ssh_target)
        cmd.append(self.helper_command)
        return cmd

    def _call_helper(
        self, request: Mapping[str, Any], timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        """
        Send one JSON request to the helper and return the parsed response.

        Raises:
            SSHTimeoutError: SSH 调用超时。
            SSHConnectionError: ssh 无法连接/启动。
            SSHBackendError: helper 非零退出或协议错误。
            HelperError: helper 返回 ``success=false``。
        """
        payload = dict(request)
        if self.ledger_path is not None and "ledger_path" not in payload:
            payload["ledger_path"] = self.ledger_path

        try:
            text = json.dumps(payload)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"helper 请求无法序列化为 JSON: {exc}") from exc

        ssh_cmd = self._build_ssh_cmd()
        effective_timeout = self.timeout_sec if timeout is None else timeout

        try:
            proc = subprocess.run(
                ssh_cmd,
                input=text,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=effective_timeout,
            )
        except subprocess.TimeoutExpired:
            logger.error("SSH helper 调用超时（%ss）", effective_timeout)
            raise SSHTimeoutError(
                f"SSH helper 调用超时（{effective_timeout}s）；作业状态未知"
            ) from None
        except OSError as exc:
            logger.error("无法启动 ssh: %s", exc)
            raise SSHConnectionError(f"无法启动 ssh: {exc}") from exc

        stdout = (proc.stdout or "").strip()
        stderr = (proc.stderr or "").strip()

        if proc.returncode == 255:
            # OpenSSH 自身错误（连接/认证/主机密钥），helper 没有启动
            detail = stderr or stdout or "无输出"
            raise SSHConnectionError(f"SSH 连接失败（exit 255）：{detail}")
        if proc.returncode != 0:
            detail = (stderr or stdout or "无输出")[-2000:]
            raise SSHBackendError(
                f"helper 异常退出（exit {proc.returncode}）：{detail}"
            )
        if not stdout:
            raise SSHProtocolError("helper 没有产生 stdout 输出")

        response = _parse_response(stdout)
        if not isinstance(response.get("success"), bool):
            raise SSHProtocolError(
                f"helper 响应缺少布尔 success 字段: {response!r}"
            )
        if not response["success"]:
            raise HelperError(
                str(response.get("error") or "helper 返回失败"),
                error_kind=response.get("error_kind"),
                response=response,
            )
        return response

    # -- operations --------------------------------------------------------

    def submit(self, job_script: str, attempt_token: Any) -> SubmissionResult:
        """
        Submit a job script (contents, not a path) and return a result.

        The token is the idempotency anchor: the helper records the claim
        *before* calling ``sbatch``.  Re-sending the same token never launches
        a second job; the recorded outcome (or "unknown, reconcile") is
        returned instead.

        Failures are reported as a ``SubmissionResult`` rather than raised:
        ``state`` is ``REJECTED`` (definitely not queued) or
        ``SUBMISSION_UNKNOWN`` (must reconcile, do not resubmit).

        Raises:
            ValueError: if ``job_script`` is blank or the token is not a UUID.
        """
        token = _token_uuid(attempt_token)
        fallback_id = attempt_id_for_token(token)
        script = job_script if isinstance(job_script, str) else str(job_script)
        if not script.strip():
            raise ValueError("job_script 不能为空")

        request = {
            "action": "submit",
            "token": str(token),
            "script": script,
        }

        try:
            response = self._call_helper(
                request, timeout=self.submit_timeout_sec
            )
        except HelperError as exc:
            payload = exc.response or {}
            default_state = (
                AttemptState.REJECTED
                if exc.error_kind == "rejected"
                else AttemptState.SUBMISSION_UNKNOWN
            )
            state = (
                _state_value(payload.get("state"), default_state)
                or default_state
            )
            return SubmissionResult(
                success=False,
                attempt_id=_uuid_or_default(payload.get("attempt_id"), fallback_id),
                job_id=payload.get("job_id"),
                state=state,
                error_message=str(exc),
                attempt_token=token,
            )
        except SSHBackendError as exc:
            # 超时/断线/协议错误：作业可能已被接受，绝不能再提交一次
            logger.error("submit 传输失败：%s", exc)
            return SubmissionResult(
                success=False,
                attempt_id=fallback_id,
                job_id=None,
                state=AttemptState.SUBMISSION_UNKNOWN,
                error_message=str(exc),
                attempt_token=token,
            )

        attempt_id = _uuid_or_default(response.get("attempt_id"), fallback_id)
        job_id = response.get("job_id")
        state = (
            _state_value(response.get("state"), AttemptState.QUEUED)
            or AttemptState.QUEUED
        )

        if not job_id:
            # 重复 token 且上次明确被拒绝时，保持 REJECTED；其余情况未知
            if state not in (
                AttemptState.REJECTED,
                AttemptState.SUBMISSION_UNKNOWN,
            ):
                state = AttemptState.SUBMISSION_UNKNOWN
            return SubmissionResult(
                success=False,
                attempt_id=attempt_id,
                job_id=None,
                state=state,
                error_message=(
                    str(response.get("message"))
                    if response.get("message")
                    else "helper 成功但未返回 job_id"
                ),
                attempt_token=token,
            )

        return SubmissionResult(
            success=True,
            attempt_id=attempt_id,
            job_id=str(job_id),
            state=state,
            error_message=None,
            attempt_token=token,
        )

    def reconcile(self, attempt_token: Any) -> ReconciliationResult:
        """
        Match an attempt token against Slurm.

        Raises:
            SSHBackendError: 查询失败。注意：查询失败**不是** 0 匹配。
        """
        token = _token_uuid(attempt_token)
        response = self._call_helper(
            {"action": "reconcile", "token": str(token)},
            timeout=self.timeout_sec,
        )
        return _reconciliation_result(response)

    def squeue_by_token(self, attempt_token: Any) -> List[JobRecord]:
        """
        Return every Slurm job whose comment is ``rl:<token>``.

        Raises:
            SSHBackendError: 查询失败。
        """
        token = _token_uuid(attempt_token)
        response = self._call_helper(
            {"action": "squeue", "token": str(token)}
        )
        return _job_records(response)

    def get_attempt_state(self, attempt_id: Any) -> AttemptState:
        """
        Return the helper ledger's state for ``attempt_id``.

        Unknown attempt ids map to ``NOT_SUBMITTED`` (this helper never
        submitted anything under that id).

        Raises:
            SSHBackendError: 查询失败。
        """
        response = self._call_helper(
            {"action": "state", "attempt_id": str(attempt_id)}
        )
        return _state_value(
            response.get("state"), AttemptState.NOT_SUBMITTED
        ) or AttemptState.NOT_SUBMITTED

    # -- legacy / convenience API -----------------------------------------

    def sbatch(self, script_path: str, attempt_token: Any = None) -> Optional[str]:
        """
        Legacy API: submit a script that already exists **on the remote host**.

        Kept for parity with :class:`LocalBackend` and the ledger's
        ``backend.sbatch(script_path, token)`` integration.  New code should
        prefer :meth:`submit`, which ships the script contents.

        Raises:
            SbatchRejected: helper 明确报告 Slurm 拒绝。
            SbatchOutcomeUnknown: 传输失败或结果无法确定。
        """
        request: Dict[str, Any] = {
            "action": "submit",
            "script_path": str(script_path),
        }
        if attempt_token is not None:
            request["token"] = str(_token_uuid(attempt_token))

        try:
            response = self._call_helper(
                request, timeout=self.submit_timeout_sec
            )
        except HelperError as exc:
            if exc.error_kind == "rejected":
                raise SbatchRejected(str(exc)) from exc
            raise SbatchOutcomeUnknown(str(exc)) from exc
        except SSHBackendError as exc:
            raise SbatchOutcomeUnknown(f"SSH/helper 调用失败：{exc}") from exc

        job_id = response.get("job_id")
        if not job_id:
            raise SbatchOutcomeUnknown(
                f"helper 成功但未返回 job_id：{response!r}"
            )
        return str(job_id)

    def squeue(self) -> List[JobRecord]:
        """Legacy API: list all jobs visible to the helper's user."""
        response = self._call_helper({"action": "squeue"})
        return _job_records(response)

    def reconcile_by_token(self, attempt_token: Any) -> ReconciliationResult:
        """Alias of :meth:`reconcile` (LocalBackend naming)."""
        return self.reconcile(attempt_token)

    def scancel(self, job_id: str) -> bool:
        """Cancel a job.  Returns False on any failure (best effort)."""
        if not job_id or not str(job_id).strip():
            raise ValueError("job_id 不能为空")
        try:
            response = self._call_helper(
                {"action": "cancel", "job_id": str(job_id).strip()}
            )
        except SSHBackendError as exc:
            logger.error("scancel 失败（job_id=%s）：%s", job_id, exc)
            return False
        return bool(response.get("cancelled", True))

    # -- watch-mode support ------------------------------------------------

    def squeue_by_job_id(self, job_id: str) -> dict:
        """
        Return raw squeue response for a specific job_id.

        Used by the watcher loop.  Returns the raw helper response dict so
        the watcher can inspect ``jobs`` without converting to JobRecord.

        Raises:
            SSHBackendError: 查询失败。
        """
        return self._call_helper(
            {"action": "squeue_job", "job_id": str(job_id).strip()}
        )

    def sacct_query(self, job_id: str) -> dict:
        """
        Query sacct for a completed or historical job.

        Returns a dict with ``found`` (bool), ``state`` (str), and timing
        fields.  When sacct is not installed on the cluster,
        ``found=False`` is returned with no error.

        Raises:
            SSHBackendError: 网络/helper 失败。
        """
        return self._call_helper(
            {"action": "sacct", "job_id": str(job_id).strip()}
        )

    def sacct_available(self) -> bool:
        """
        Return True if sacct is available on the remote cluster.

        Caches the result for the lifetime of this backend instance.
        """
        if not hasattr(self, "_sacct_available_cache"):
            try:
                resp = self._call_helper({"action": "sacct_available"})
                self._sacct_available_cache = bool(resp.get("available", False))
            except SSHBackendError:
                self._sacct_available_cache = False
        return self._sacct_available_cache


# ---------------------------------------------------------------------------
# Response parsing
# ---------------------------------------------------------------------------


def _parse_response(stdout: str) -> Dict[str, Any]:
    """
    Parse the helper response, tolerating MOTD/banner lines before the JSON.

    The helper writes exactly one JSON object line; ssh may prepend a login
    banner, so scan from the last line backwards.
    """
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    raise SSHProtocolError(
        f"helper 输出不是合法 JSON：{stdout[:500]!r}"
    )


def _reconciliation_result(response: Mapping[str, Any]) -> ReconciliationResult:
    try:
        matched = int(response.get("matched") or 0)
    except (TypeError, ValueError):
        raise SSHProtocolError(
            f"helper 的 matched 不是整数: {response.get('matched')!r}"
        ) from None

    job_ids = [
        str(job_id)
        for job_id in (response.get("job_ids") or [])
        if job_id is not None
    ]
    job_id = response.get("job_id")
    if job_id is not None:
        job_id = str(job_id)
    if job_id is None and matched == 1 and job_ids:
        job_id = job_ids[0]

    new_state = _state_value(
        response.get("state", response.get("new_state")), None
    )
    return ReconciliationResult(
        matched=matched,
        job_id=job_id,
        job_ids=job_ids,
        new_state=new_state,
        message=str(response.get("message") or ""),
    )


__all__ = [
    "SSHBackend",
    "SSHBackendError",
    "SSHTimeoutError",
    "SSHConnectionError",
    "SSHProtocolError",
    "HelperError",
    "attempt_id_for_token",
    "DEFAULT_HELPER_COMMAND",
]

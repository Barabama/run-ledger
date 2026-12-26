"""
Run Ledger MCP 服务层 — ``RunLedgerService``.

``service.py`` 是 MCP 工具函数与 :class:`~runledger.backends.ssh.SSHBackend`
之间的薄业务层（见 ``docs/planning/16-mcp-concept-design.md`` §7.3）：

* MCP 工具函数只做参数校验与格式转换，业务调用集中在这里，可被测试独立调用。
* 所有对 :class:`SSHBackend` 的调用都是**同步** subprocess 调用，统一用
  :func:`asyncio.to_thread` 包装，避免阻塞事件循环。
* 传输/helper 错误（:class:`SSHBackendError` 及其子类）被转换为
  :class:`McpServiceError`，``error_code`` 遵循设计文档 §11 的错误码表。

本模块不依赖 ``mcp`` SDK，只依赖标准库与 ``runledger`` 核心包，便于在
未安装 ``mcp`` extra 的机器上导入和测试。

无全局状态：每个 :class:`RunLedgerService` 实例独立持有自己的
``SSHBackend`` 与 digest :class:`~runledger.mcp.digest_store.DigestStore`。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence

from runledger.backends.ssh import (
    HelperError,
    SSHBackend,
    SSHBackendError,
    SSHConnectionError,
    SSHProtocolError,
    SSHTimeoutError,
)
from runledger.config import ClusterConfig
from runledger.models import (
    AttemptState,
    JobRecord,
    ReconciliationResult,
)

from .digest_store import DEFAULT_TTL_SEC, DigestStore

if TYPE_CHECKING:  # pragma: no cover - typing only
    from runledger.models import ResourceSpec

__all__ = [
    "McpServiceError",
    "RunLedgerService",
    # Error codes (design doc §11)
    "ERROR_SSH_CONNECTION_FAILED",
    "ERROR_HELPER_ERROR",
    "ERROR_JOB_NOT_FOUND",
    "ERROR_INVALID_ARGUMENT",
]


# ---------------------------------------------------------------------------
# Error codes (docs/planning/16-mcp-concept-design.md §11)
# ---------------------------------------------------------------------------

ERROR_SSH_CONNECTION_FAILED = "ssh_connection_failed"
ERROR_HELPER_ERROR = "helper_error"
ERROR_JOB_NOT_FOUND = "job_not_found"
ERROR_INVALID_ARGUMENT = "invalid_argument"

_PREVIEW_TTL_SECONDS = int(DEFAULT_TTL_SEC)  # 900 s = 15 min (design doc §8.2)
_DEFAULT_PING_TIMEOUT_SEC = 10


class McpServiceError(RuntimeError):
    """
    MCP 服务层错误。

    ``error_code`` 对应设计文档 §11 的错误码（``ssh_connection_failed`` /
    ``helper_error`` / ``job_not_found`` / ``invalid_argument``），MCP 工具层据此构造
    ``{"success": false, "error": error_code, "message": ...}`` 响应。

    ``details`` 保留底层诊断信息（如 helper 响应体），不会包含凭据。
    """

    def __init__(
        self,
        message: str,
        error_code: str,
        details: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.details: Dict[str, Any] = dict(details or {})

    def to_dict(self) -> Dict[str, Any]:
        """序列化为设计文档 §11 的统一失败格式。"""
        return {
            "success": False,
            "error": self.error_code,
            "message": self.message,
            "details": dict(self.details),
        }

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        return f"McpServiceError({self.error_code!r}, {self.message!r})"


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def _iso(value: Any) -> Optional[str]:
    """Serialize a datetime (or passthrough string) to ISO 8601, else None."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    text = str(value).strip()
    return text or None


def _comment_token(comment: Optional[str]) -> Optional[str]:
    """Extract ``<token>`` from a ``rl:<token>`` Slurm comment."""
    if not comment or not comment.startswith("rl:"):
        return None
    token = comment[len("rl:") :].strip()
    return token or None


def _job_record_to_dict(record: JobRecord) -> Dict[str, Any]:
    """
    Flatten a :class:`JobRecord` into an MCP-facing dict.

    Required keys: ``job_id``, ``state``, ``name``, ``partition``, ``nodes``,
    ``comment``, ``start_time``, ``end_time``.  The helper's ``squeue`` format
    (``%i|%T|%k|%V|%S|%e|%r``) carries no job name, partition or node list, so
    ``partition`` and ``nodes`` are ``None`` until the helper format exposes
    them; ``name`` is likewise ``None``.
    Extra keys (``attempt_id``, ``attempt_token``, ``reason``, ...) are added
    for the agent's convenience.
    """
    token = _comment_token(record.comment)
    return {
        "job_id": str(record.job_id),
        "state": str(record.slurm_state),
        "name": None,
        "partition": None,
        "nodes": None,
        "comment": record.comment,
        "start_time": _iso(record.start_time),
        "end_time": _iso(record.end_time),
        # Extra context
        "reason": record.reason,
        "exit_code": record.exit_code,
        "submit_time": _iso(record.submit_time),
        "last_updated": _iso(record.last_updated),
        "attempt_id": record.attempt_id,
        "attempt_token": token,
    }


def _raw_job_to_dict(job: Mapping[str, Any]) -> Dict[str, Any]:
    """
    Normalize one raw helper ``squeue`` job dict to the same shape as
    :func:`_job_record_to_dict`.

    Raw helpers (e.g. ``LocalBackend``-style fakes) may already include
    ``name`` / ``partition`` / ``nodes``; those are kept, otherwise ``None``.
    """
    comment = job.get("comment")
    token = _comment_token(comment)
    state = job.get("slurm_state", job.get("state"))
    return {
        "job_id": None if job.get("job_id") is None else str(job.get("job_id")),
        "state": None if state is None else str(state),
        "name": job.get("name"),
        "partition": job.get("partition"),
        "nodes": job.get("nodes"),
        "comment": comment,
        "start_time": _iso(job.get("start_time")),
        "end_time": _iso(job.get("end_time")),
        # Extra context
        "reason": job.get("reason"),
        "exit_code": job.get("exit_code"),
        "submit_time": _iso(job.get("submit_time")),
        "attempt_id": job.get("attempt_id"),
        "attempt_token": token,
    }


def _reconciliation_to_dict(
    result: ReconciliationResult, attempt_token: Optional[str] = None
) -> Dict[str, Any]:
    """Serialize a :class:`ReconciliationResult` to a JSON-friendly dict."""
    return {
        "matched": result.matched,
        "job_id": result.job_id,
        "job_ids": list(result.job_ids),
        "new_state": (
            result.new_state.value if result.new_state is not None else None
        ),
        "message": result.message,
        "attempt_token": attempt_token,
    }


def _state_value(state: Any) -> str:
    """Return the enum value for an :class:`AttemptState` (or its str form)."""
    if isinstance(state, AttemptState):
        return state.value
    try:
        return AttemptState(state).value
    except (ValueError, TypeError):
        return str(state).lower()


# ---------------------------------------------------------------------------
# Digest canonicalization (design doc §8.1, implemented in digest_store)
# ---------------------------------------------------------------------------


def _canonical_submit_spec(
    cluster: str, job_script: str, resources_fingerprint: Optional[str] = None
) -> Dict[str, Any]:
    """Canonical submit spec bound by a preview-submit digest.

    The digest always covers ``cluster`` + ``job_script`` (per the MCP design
    contract); an optional resource fingerprint is added when a
    :class:`~runledger.models.ResourceSpec` is supplied, so resource changes
    also invalidate the approval.
    """
    spec: Dict[str, Any] = {"cluster": cluster, "job_script": job_script}
    if resources_fingerprint:
        spec["resources"] = resources_fingerprint
    return spec


def _canonical_cancel_spec(cluster: str, job_id: str) -> Dict[str, Any]:
    """Canonical cancel spec bound by a preview-cancel digest."""
    return {"cluster": cluster, "job_id": job_id}


# ---------------------------------------------------------------------------
# RunLedgerService
# ---------------------------------------------------------------------------


class RunLedgerService:
    """
    面向 MCP 的 Run Ledger 服务层（单集群）。

    Args:
        cluster_name: 集群名（用于错误信息与 digest 绑定）。
        config: 该集群的 :class:`ClusterConfig`。通过
            :meth:`ClusterConfig.to_ssh_config` 转换为
            :class:`SSHBackend` 关键字参数。
        backend: 可选，直接注入一个 :class:`SSHBackend`（测试或复用现有连接）。
            注入后 ``config`` 仅用于记录。

    ``SSHBackend`` 在第一次访问 :attr:`backend` 时惰性构建，因此构造
    ``RunLedgerService`` 不会触发任何 SSH 连接。
    """

    def __init__(
        self,
        cluster_name: str,
        config: ClusterConfig,
        backend: Optional[SSHBackend] = None,
    ) -> None:
        import warnings
        warnings.warn(
            "runledger.mcp.service.RunLedgerService 为旧版 MCP 薄封装，将在 0.2.x 废弃移除；"
            "请使用 runledger.service.RunService（SDK/CLI/MCP 共用）。",
            DeprecationWarning, stacklevel=2,
        )
        if not isinstance(cluster_name, str) or not cluster_name.strip():
            raise ValueError("cluster_name 不能为空")
        if config is None and backend is None:
            raise ValueError("RunLedgerService 需要 config 或 backend")
        self.cluster_name = cluster_name
        self.config = config
        self._backend: Optional[SSHBackend] = backend
        self._digest_store = DigestStore()

    # -- backend ------------------------------------------------------------

    @property
    def backend(self) -> SSHBackend:
        """Lazily-built :class:`SSHBackend` for this cluster."""
        if self._backend is None:
            self._backend = self._build_backend(self.config)
        return self._backend

    @property
    def digest_store(self) -> DigestStore:
        """The service-local approval digest store (preview tools register here)."""
        return self._digest_store

    @staticmethod
    def _build_backend(config: ClusterConfig) -> SSHBackend:
        """Build an SSHBackend from a :class:`ClusterConfig`."""
        kwargs = config.to_ssh_config()
        # identity_file -> ssh_key
        identity = kwargs.pop("identity_file", None)
        if identity:
            kwargs["ssh_key"] = identity
        return SSHBackend(**kwargs)

    # -- error conversion ----------------------------------------------------

    @staticmethod
    def _translate(exc: SSHBackendError, context: str) -> McpServiceError:
        """Map an SSHBackendError to an McpServiceError with a design-doc code."""
        message = f"{context}: {exc}"
        if isinstance(exc, SSHConnectionError):
            return McpServiceError(message, ERROR_SSH_CONNECTION_FAILED)
        if isinstance(exc, SSHTimeoutError):
            # The design-doc error table has no separate timeout code; a
            # timeout means the SSH call did not complete, so report it as a
            # connection failure.
            return McpServiceError(message, ERROR_SSH_CONNECTION_FAILED)
        if isinstance(exc, HelperError):
            details: Dict[str, Any] = {"error_kind": exc.error_kind}
            # Keep only safe, non-secret fields from the helper response.
            for key in ("state", "attempt_id", "attempt_token", "job_id", "matched"):
                if key in exc.response:
                    value = exc.response[key]
                    details[key] = (
                        value.value if isinstance(value, AttemptState) else value
                    )
            return McpServiceError(message, ERROR_HELPER_ERROR, details)
        if isinstance(exc, SSHProtocolError):
            return McpServiceError(message, ERROR_HELPER_ERROR)
        # Any other SSHBackendError: helper exited non-zero or was unreachable
        # in an unspecified way; treat as helper_error.
        return McpServiceError(message, ERROR_HELPER_ERROR)

    async def _call(self, context: str, fn: Any, *args: Any, **kwargs: Any) -> Any:
        """Run a sync backend call in a worker thread, translating SSH errors."""
        try:
            return await asyncio.to_thread(fn, *args, **kwargs)
        except SSHBackendError as exc:
            raise self._translate(exc, context) from exc

    # -- read tools (L0) -----------------------------------------------------

    async def list_jobs(self, limit: int = 50) -> List[Dict[str, Any]]:
        """
        List jobs currently visible in ``squeue``.

        Returns a list of dicts with keys ``job_id``, ``state``, ``name``,
        ``partition``, ``nodes``, ``comment``, ``start_time``, ``end_time``
        (plus extra context such as ``reason`` and ``attempt_token``).

        Args:
            limit: Maximum number of jobs to return; <= 0 means no limit.
        """
        context = f"[{self.cluster_name}] squeue 失败"
        # Ask the helper directly so the full squeue row (job name, partition,
        # node list) survives; ``SSHBackend.squeue()`` projects rows onto
        # ``JobRecord``, which has no such fields.  Fakes/tests may instead
        # provide ``squeue()``; fall back to it when no ``jobs`` key is found.
        response = await self._call(
            context, self.backend._call_helper, {"action": "squeue"}
        )
        jobs = response.get("jobs") if isinstance(response, Mapping) else None
        if jobs is None:
            records = await self._call(context, self.backend.squeue)
            items = [_job_record_to_dict(record) for record in records]
        else:
            items = [_raw_job_to_dict(job) for job in jobs if isinstance(job, Mapping)]
        if limit is not None and limit > 0:
            items = items[:limit]
        return items

    async def get_job_status(self, job_id: str) -> Dict[str, Any]:
        """
        Look up one job by Slurm job_id.

        Returns a normalized job dict (see :meth:`list_jobs`) when the job is
        live, else ``{"error": "not_found"}``.  Transport failures are raised
        as :class:`McpServiceError`.
        """
        job_id = str(job_id).strip()
        if not job_id:
            raise ValueError("job_id 不能为空")
        response = await self._call(
            f"[{self.cluster_name}] 查询 job {job_id} 失败",
            self.backend.squeue_by_job_id,
            job_id,
        )
        jobs = response.get("jobs") if isinstance(response, Mapping) else None
        if not jobs:
            return {
                "error": "not_found",
                "code": ERROR_JOB_NOT_FOUND,
                "job_id": job_id,
            }
        job = jobs[0]
        if not isinstance(job, Mapping):
            raise McpServiceError(
                f"helper 返回的 job 不是对象: {job!r}", ERROR_HELPER_ERROR
            )
        return _raw_job_to_dict(job)

    async def get_attempt_state(self, attempt_id: str) -> Dict[str, Any]:
        """
        Return the helper ledger's lifecycle state for ``attempt_id``.

        The helper maps unknown attempt ids to ``not_submitted``; this is
        reported as a normal result (``known=False``), not an error.
        """
        attempt_id = str(attempt_id).strip()
        if not attempt_id:
            raise ValueError("attempt_id 不能为空")
        state = await self._call(
            f"[{self.cluster_name}] 查询 attempt {attempt_id} 状态失败",
            self.backend.get_attempt_state,
            attempt_id,
        )
        return {"attempt_id": attempt_id, "state": _state_value(state)}

    async def ping(self) -> Dict[str, Any]:
        """Ping the remote helper; returns the raw helper response."""
        return await self._call(
            f"[{self.cluster_name}] ping 失败",
            self.backend._call_helper,
            {"action": "ping"},
            timeout=_DEFAULT_PING_TIMEOUT_SEC,
        )

    async def reconcile_by_token(self, attempt_token: str) -> Dict[str, Any]:
        """
        Find Slurm jobs whose comment is ``rl:<attempt_token>``.

        Returns a serialized :class:`ReconciliationResult`:
        ``matched`` (0/1/>1), ``job_id``, ``job_ids``, ``new_state``, ``message``.
        A transport failure raises :class:`McpServiceError` and is **never**
        reported as ``matched == 0``.
        """
        token = str(attempt_token).strip()
        if not token:
            raise ValueError("attempt_token 不能为空")
        try:
            result = await asyncio.to_thread(self.backend.reconcile, token)
        except ValueError as exc:
            # backend rejects non-UUID tokens
            raise McpServiceError(str(exc), ERROR_INVALID_ARGUMENT) from exc
        except SSHBackendError as exc:
            raise self._translate(
                exc, f"[{self.cluster_name}] 按 token 对账失败"
            ) from exc
        return _reconciliation_to_dict(result, attempt_token=token)

    # -- preview tools (L1) ----------------------------------------------------

    def _check_cluster(self, cluster: str) -> None:
        """Reject previews for a cluster other than this service's cluster."""
        if cluster != self.cluster_name:
            raise McpServiceError(
                f"preview 的 cluster 为 {cluster!r}，但当前服务绑定 "
                f"{self.cluster_name!r}",
                ERROR_INVALID_ARGUMENT,
            )

    async def preview_submit(
        self,
        job_script: str,
        cluster: str,
        resources_summary: str = "",
        resources: Optional["ResourceSpec"] = None,
    ) -> Dict[str, Any]:
        """
        Build a submit preview: ``job_script`` + ``resources_summary`` + digest.

        Does **not** write the ledger or call sbatch.  The digest is registered
        in this service's :class:`DigestStore` (TTL 15 min, one-time use) and is
        bound to the canonical ``(action, cluster, job_script,
        resources_summary, resources fingerprint)`` spec.

        Returns::

            {"preview": {"cluster", "job_script", "resources_summary",
                         "digest", "resources", "expires_in_sec"}}
        """
        self._check_cluster(cluster)
        if not isinstance(job_script, str) or not job_script.strip():
            raise McpServiceError("job_script 不能为空", ERROR_INVALID_ARGUMENT)

        spec = _canonical_submit_spec(
            cluster,
            job_script,
            resources.fingerprint() if resources is not None else None,
        )
        digest = self._digest_store.create(spec, cluster, "submit")

        preview: Dict[str, Any] = {
            "cluster": cluster,
            "job_script": job_script,
            "resources_summary": resources_summary,
            "digest": digest,
            "expires_in_sec": _PREVIEW_TTL_SECONDS,
        }
        if resources is not None:
            preview["resources"] = resources.to_dict()
        return {"preview": preview}

    async def preview_cancel(self, job_id: str, cluster: str) -> Dict[str, Any]:
        """
        Build a cancel preview with an approval digest.

        Does **not** execute scancel.  Returns::

            {"preview": {"action": "cancel", "job_id", "cluster", "digest",
                         "expires_in_sec"}}
        """
        self._check_cluster(cluster)
        job_id = str(job_id).strip()
        if not job_id:
            raise McpServiceError("job_id 不能为空", ERROR_INVALID_ARGUMENT)
        spec = _canonical_cancel_spec(cluster, job_id)
        digest = self._digest_store.create(spec, cluster, "cancel")
        return {
            "preview": {
                "action": "cancel",
                "job_id": job_id,
                "cluster": cluster,
                "digest": digest,
                "expires_in_sec": _PREVIEW_TTL_SECONDS,
            }
        }


# Keep the public exception surface explicit for tool modules.
SSH_BACKEND_ERRORS: Sequence[type] = (
    SSHBackendError,
    SSHTimeoutError,
    SSHConnectionError,
    SSHProtocolError,
    HelperError,
)

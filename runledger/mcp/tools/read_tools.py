"""
L0 read-only MCP tools for Run Ledger.

Every tool on this layer is a pure observation of cluster / ledger state: it
never submits, cancels, reconciles, or writes the ledger. The four tools are:

- rl_list        list recent Slurm jobs on a cluster
- rl_status      Slurm status of a single job_id
- rl_show_intent recorded attempt state for an attempt_id (UUID)
- rl_doctor      connectivity / helper health check

Tools follow the pattern

    register_read_tools(server, service_factory)

where ``service_factory(cluster) -> RunLedgerService`` is the server-wide
provider (see ``runledger.mcp.server``). Each tool is registered on an
``mcp`` 2.x ``MCPServer`` via ``@server.tool()``.

All service methods are coroutines, so each tool is ``async`` and awaits its
call. Failures are normalized to a JSON error payload
``{"error": <code>, "message": <text>}`` rather than raised, which keeps the
MCP invocation itself successful so the agent can reason about the failure.
``McpServiceError`` carries a stable ``error_code``; any unexpected exception
is reported as ``internal_error`` after being logged.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import warnings
from typing import TYPE_CHECKING, Any, Callable

from ..service import McpServiceError, RunLedgerService

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

logger = logging.getLogger(__name__)

__all__ = [
    "READ_TOOL_NAMES",
    "register_read_tools",
    "rl_list",
    "rl_status",
    "rl_show_intent",
    "rl_doctor",
]

#: Canonical names of the L0 tools, in registration order. Referenced by the
#: server when advertising / filtering tools and by tests.
READ_TOOL_NAMES = ("rl_list", "rl_status", "rl_show_intent", "rl_doctor")

#: Default page size for ``rl_list``.
RL_LIST_DEFAULT_LIMIT = 50
#: Upper bound for ``rl_list``, matching the design-doc cap.
RL_LIST_MAX_LIMIT = 100


def _to_json(payload: Any) -> str:
    """Serialize a tool payload deterministically and safely.

    ``default=str`` keeps datetimes / UUIDs / enums (all common in ledger
    records) JSON-serializable without callers having to pre-transform them.
    ``ensure_ascii=False`` keeps Chinese job names and messages readable.
    """
    return json.dumps(payload, ensure_ascii=False, default=str, sort_keys=False)


def _error_payload(code: str, message: str) -> dict[str, Any]:
    return {"error": code, "message": message}


async def _maybe_await(value: Any) -> Any:
    """Await *value* when it is awaitable; otherwise return it unchanged.

    Service methods are expected to be coroutines (the tools themselves are
    ``async``), but a synchronous fake or an accidental plain return should
    still work rather than raising ``object is not awaitable``.
    """
    if inspect.isawaitable(value):
        return await value
    return value


async def _invoke(
    *,
    tool: str,
    cluster: str,
    service_factory: Callable[[str], RunLedgerService],
    method_name: str,
    **kwargs: Any,
) -> tuple[bool, Any]:
    """Shared call plumbing for every L0 tool.

    Returns ``(True, result)`` on success or ``(False, error_payload)`` on a
    handled failure. Keeping the two cases distinct means a legitimate result
    that happens to contain an ``"error"`` field is never mistaken for a
    transport/service failure.
    """
    try:
        service = service_factory(cluster)
    except McpServiceError as exc:
        logger.info("tool %s: service_factory failed for cluster %s: %s", tool, cluster, exc)
        return False, _error_payload(exc.error_code, str(exc))
    except Exception as exc:
        logger.exception("tool %s: unexpected service_factory error", tool)
        return False, _error_payload("internal_error", f"service factory failed: {exc}")

    try:
        method = getattr(service, method_name)
        if asyncio.iscoroutinefunction(method):
            # The production service layer is async; await it directly.
            return True, await method(**kwargs)
        # Tolerate a synchronous service implementation (test doubles, fakes).
        return True, await _maybe_await(method(**kwargs))
    except McpServiceError as exc:
        logger.info("tool %s: %s returned error %s: %s", tool, method_name, exc.error_code, exc)
        return False, _error_payload(exc.error_code, str(exc))
    except Exception as exc:
        logger.exception("tool %s: unexpected error in %s", tool, method_name)
        return False, _error_payload("internal_error", f"{method_name} failed: {exc}")


# ---------------------------------------------------------------------------
# Tool implementations
#
# These are plain module-level coroutines. ``register_read_tools`` wraps each
# one in a closure bound to ``service_factory`` and registers that closure
# with ``@server.tool(name=...)``. Keeping the bodies at module scope makes
# them directly unit-testable without an MCPServer.
# ---------------------------------------------------------------------------


async def rl_list(
    *,
    cluster: str,
    limit: int,
    service_factory: Callable[[str], RunLedgerService],
) -> str:
    """List recent Slurm jobs from the Run Ledger cluster. Returns job_id, state, name, partition."""
    if not isinstance(limit, int) or isinstance(limit, bool):
        return _to_json(_error_payload("invalid_argument", f"limit must be an integer, got {limit!r}"))
    if limit < 1 or limit > RL_LIST_MAX_LIMIT:
        return _to_json(
            _error_payload(
                "invalid_argument",
                f"limit must be between 1 and {RL_LIST_MAX_LIMIT}, got {limit}",
            )
        )

    ok, result = await _invoke(
        tool="rl_list",
        cluster=cluster,
        service_factory=service_factory,
        method_name="list_jobs",
        limit=limit,
    )
    if not ok:
        return _to_json(result)
    # ``list_jobs`` is specified to return a list; serialize it directly so the
    # tool result is a JSON array.
    return _to_json(result)


async def rl_status(
    *,
    cluster: str,
    job_id: str,
    service_factory: Callable[[str], RunLedgerService],
) -> str:
    """Get the current Slurm status of a specific job by job_id."""
    if not job_id or not job_id.strip():
        return _to_json(_error_payload("invalid_argument", "job_id must be a non-empty string"))

    _ok, result = await _invoke(
        tool="rl_status",
        cluster=cluster,
        service_factory=service_factory,
        method_name="get_job_status",
        job_id=job_id.strip(),
    )
    return _to_json(result)


async def rl_show_intent(
    *,
    cluster: str,
    attempt_id: str,
    service_factory: Callable[[str], RunLedgerService],
) -> str:
    """Show the recorded attempt state for a given attempt_id (UUID)."""
    if not attempt_id or not attempt_id.strip():
        return _to_json(_error_payload("invalid_argument", "attempt_id must be a non-empty string"))

    _ok, result = await _invoke(
        tool="rl_show_intent",
        cluster=cluster,
        service_factory=service_factory,
        method_name="get_attempt_state",
        attempt_id=attempt_id.strip(),
    )
    return _to_json(result)


async def rl_doctor(
    *,
    cluster: str,
    service_factory: Callable[[str], RunLedgerService],
) -> str:
    """Check connectivity and helper health for a Run Ledger cluster. Safe read-only diagnostic."""
    ok, result = await _invoke(
        tool="rl_doctor",
        cluster=cluster,
        service_factory=service_factory,
        method_name="ping",
    )
    if not ok:
        return _to_json({**result, "cluster": cluster, "ok": False})

    # ``ping()`` returns the raw helper response. Treat a reachable helper with
    # an affirmative health flag as ok; anything else is a degraded diagnostic
    # (returned, not raised, so the agent sees the raw reason).
    healthy = False
    if isinstance(result, dict):
        # Real helper ping response shape (helper.py):
        #   {"success": True, "pong": True, "version": 1, "ledger_path": ..., "error": None}
        healthy = result.get("success") is True and result.get("pong") is True
        return _to_json({**result, "cluster": cluster, "ok": healthy})
    if result is not None:
        healthy = bool(result)
    return _to_json({"cluster": cluster, "ok": healthy, "ping": result})


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------


def register_read_tools(
    server: "MCPServer",
    service_factory: Callable[[str], RunLedgerService],
) -> None:
    """Register the four L0 read-only tools on *server*.

    Parameters
    ----------
    server:
        An ``mcp`` 2.x ``MCPServer`` instance.
    service_factory:
        ``cluster -> RunLedgerService`` provider owned by the server. The
        factory is called per tool invocation so per-cluster connection
        state stays in one place.
    """
    warnings.warn(
        "register_read_tools（旧版 L0 工具注册器）将在 0.2.x 废弃移除；"
        "请使用 runledger.mcp.server.build_server（默认统一 6 工具）",
        DeprecationWarning,
        stacklevel=2,
    )

    @server.tool(name="rl_list")
    async def _rl_list(cluster: str, limit: int = RL_LIST_DEFAULT_LIMIT) -> str:
        """List recent Slurm jobs from the Run Ledger cluster. Returns job_id, state, name, partition."""
        return await rl_list(cluster=cluster, limit=limit, service_factory=service_factory)

    @server.tool(name="rl_status")
    async def _rl_status(cluster: str, job_id: str) -> str:
        """Get the current Slurm status of a specific job by job_id."""
        return await rl_status(cluster=cluster, job_id=job_id, service_factory=service_factory)

    @server.tool(name="rl_show_intent")
    async def _rl_show_intent(cluster: str, attempt_id: str) -> str:
        """Show the recorded attempt state for a given attempt_id (UUID)."""
        return await rl_show_intent(
            cluster=cluster, attempt_id=attempt_id, service_factory=service_factory
        )

    @server.tool(name="rl_doctor")
    async def _rl_doctor(cluster: str) -> str:
        """Check connectivity and helper health for a Run Ledger cluster. Safe read-only diagnostic."""
        return await rl_doctor(cluster=cluster, service_factory=service_factory)

    logger.debug("registered L0 read tools: %s", ", ".join(READ_TOOL_NAMES))

"""
L1 preview-only MCP tools for Run Ledger.

Every tool on this layer is side-effect free with respect to the authoritative
ledger: it builds a preview and registers an in-process approval digest, but
it never submits to Slurm, cancels anything, or writes the ledger. The two
tools are:

- rl_preview_submit   preview a job submission, return job script + digest
- rl_preview_cancel   preview a job cancellation, return job_id + digest

The digest returned here is an *approval token*, not an authorization: the
agent must show the preview (the full ``job_script`` for submit) to the user
and wait for explicit confirmation before it may call the corresponding write
tool (``rl_submit`` / ``rl_cancel``) with that digest. See
``docs/planning/09-security-and-approval.md`` and
``docs/planning/16-mcp-concept-design.md`` §8.

Tools follow the pattern

    register_preview_tools(server, service_factory)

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

import json
import logging
import warnings
from typing import TYPE_CHECKING, Any, Callable, Optional

from ..service import McpServiceError, RunLedgerService

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

logger = logging.getLogger(__name__)

__all__ = [
    "PREVIEW_TOOL_NAMES",
    "register_preview_tools",
    "rl_preview_submit",
    "rl_preview_cancel",
]

#: Canonical names of the L1 preview tools, in registration order. Referenced
#: by the server when advertising / filtering tools and by tests.
PREVIEW_TOOL_NAMES = ("rl_preview_submit", "rl_preview_cancel")

#: The warning attached to every preview payload. It must stay visible to the
#: agent (and therefore to the user) so a preview is never confused with an
#: actual submission or cancellation.
SUBMIT_PREVIEW_WARNING = (
    "This is a preview only. Submit requires explicit user approval."
)
CANCEL_PREVIEW_WARNING = (
    "This is a preview only. Cancel requires explicit user approval."
)


def _to_json(payload: Any) -> str:
    """Serialize a tool payload deterministically and safely.

    ``default=str`` keeps datetimes / UUIDs / enums (all common in ledger
    records) JSON-serializable without callers having to pre-transform them.
    ``ensure_ascii=False`` keeps Chinese job names and messages readable.
    """
    return json.dumps(payload, ensure_ascii=False, default=str, sort_keys=False)


def _error_payload(code: str, message: str) -> dict[str, Any]:
    return {"error": code, "message": message}


async def _invoke(
    *,
    tool: str,
    cluster: str,
    service_factory: Callable[[str], RunLedgerService],
    method_name: str,
    method_kwargs: Optional[dict[str, Any]] = None,
) -> tuple[bool, Any]:
    """Shared call plumbing for every L1 tool.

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
        return True, await method(**(method_kwargs or {}))
    except McpServiceError as exc:
        logger.info("tool %s: %s returned error %s: %s", tool, method_name, exc.error_code, exc)
        return False, _error_payload(exc.error_code, str(exc))
    except Exception as exc:
        logger.exception("tool %s: unexpected error in %s", tool, method_name)
        return False, _error_payload("internal_error", f"{method_name} failed: {exc}")


# ---------------------------------------------------------------------------
# Tool implementations
#
# These are plain module-level coroutines. ``register_preview_tools`` wraps
# each one in a closure bound to ``service_factory`` and registers that
# closure with ``@server.tool(name=...)``. Keeping the bodies at module scope
# makes them directly unit-testable without an MCPServer.
# ---------------------------------------------------------------------------


async def rl_preview_submit(
    *,
    cluster: str,
    job_script: str,
    resources_summary: str = "",
    service_factory: Callable[[str], RunLedgerService],
) -> str:
    """Preview a job submission — returns the job script, cluster, and an approval digest. DOES NOT submit. The agent MUST show this preview to the user and wait for explicit confirmation before calling rl_submit."""
    if not isinstance(cluster, str) or not cluster.strip():
        return _to_json(_error_payload("invalid_argument", "cluster must be a non-empty string"))
    if not isinstance(job_script, str) or not job_script.strip():
        return _to_json(_error_payload("invalid_argument", "job_script must be a non-empty string"))
    resources_summary = resources_summary or ""
    if not isinstance(resources_summary, str):
        return _to_json(
            _error_payload("invalid_argument", "resources_summary must be a string")
        )

    ok, result = await _invoke(
        tool="rl_preview_submit",
        cluster=cluster,
        service_factory=service_factory,
        method_name="preview_submit",
        method_kwargs={
            "job_script": job_script,
            "cluster": cluster,
            "resources_summary": resources_summary,
        },
    )
    if not ok:
        return _to_json(result)

    # The service owns digest creation (DigestStore, TTL 15 min, one-time
    # use); surface it verbatim under a fixed preview shape.
    preview_data = result.get("preview", {}) if isinstance(result, dict) else {}
    digest = preview_data.get("digest")
    if not digest:
        logger.error("tool rl_preview_submit: service returned no digest: %r", result)
        return _to_json(
            _error_payload("internal_error", "preview service returned no digest")
        )
    return _to_json(
        {
            "preview": {
                "cluster": cluster,
                "job_script": job_script,
                "resources_summary": resources_summary,
                "digest": digest,
                "warning": SUBMIT_PREVIEW_WARNING,
            }
        }
    )


async def rl_preview_cancel(
    *,
    cluster: str,
    job_id: str,
    service_factory: Callable[[str], RunLedgerService],
) -> str:
    """Preview a job cancellation — returns the job_id and cluster, and an approval digest. DOES NOT cancel. The agent MUST show this preview to the user and wait for explicit confirmation before calling rl_cancel."""
    if not isinstance(cluster, str) or not cluster.strip():
        return _to_json(_error_payload("invalid_argument", "cluster must be a non-empty string"))
    if not isinstance(job_id, str) or not job_id.strip():
        return _to_json(_error_payload("invalid_argument", "job_id must be a non-empty string"))
    job_id = job_id.strip()

    ok, result = await _invoke(
        tool="rl_preview_cancel",
        cluster=cluster,
        service_factory=service_factory,
        method_name="preview_cancel",
        method_kwargs={"job_id": job_id, "cluster": cluster},
    )
    if not ok:
        return _to_json(result)

    preview_data = result.get("preview", {}) if isinstance(result, dict) else {}
    digest = preview_data.get("digest")
    if not digest:
        logger.error("tool rl_preview_cancel: service returned no digest: %r", result)
        return _to_json(
            _error_payload("internal_error", "preview service returned no digest")
        )
    return _to_json(
        {
            "preview": {
                "action": "cancel",
                "cluster": cluster,
                "job_id": job_id,
                "digest": digest,
                "warning": CANCEL_PREVIEW_WARNING,
            }
        }
    )


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------


def register_preview_tools(
    server: "MCPServer",
    service_factory: Callable[[str], RunLedgerService],
) -> None:
    """Register the two L1 preview-only tools on *server*.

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
        "register_preview_tools（旧版 L1 工具注册器，进程内 DigestStore）将在 0.2.x 废弃移除；"
        "请使用 runledger.mcp.server.build_server 与持久化 approval_grants",
        DeprecationWarning,
        stacklevel=2,
    )

    @server.tool(name="rl_preview_submit")
    async def _rl_preview_submit(
        cluster: str, job_script: str, resources_summary: str = ""
    ) -> str:
        """Preview a job submission — returns the job script, cluster, and an approval digest. DOES NOT submit. The agent MUST show this preview to the user and wait for explicit confirmation before calling rl_submit."""
        return await rl_preview_submit(
            cluster=cluster,
            job_script=job_script,
            resources_summary=resources_summary,
            service_factory=service_factory,
        )

    @server.tool(name="rl_preview_cancel")
    async def _rl_preview_cancel(cluster: str, job_id: str) -> str:
        """Preview a job cancellation — returns the job_id and cluster, and an approval digest. DOES NOT cancel. The agent MUST show this preview to the user and wait for explicit confirmation before calling rl_cancel."""
        return await rl_preview_cancel(
            cluster=cluster,
            job_id=job_id,
            service_factory=service_factory,
        )

    logger.debug("registered L1 preview tools: %s", ", ".join(PREVIEW_TOOL_NAMES))

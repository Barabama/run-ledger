"""Run Ledger MCP server (unified tool surface).

Default surface (read + preview only):
    rl_list, rl_status, rl_show_intent, rl_doctor, rl_preview_submit, rl_preview_cancel

Write capabilities are opt-in per capability via ``--allow-write``:
    --allow-write submit     -> adds rl_submit (requires approval_digest from rl_preview_submit)
    --allow-write cancel     -> adds rl_cancel (requires approval_digest from rl_preview_cancel)
    --allow-write reconcile  -> adds rl_reconcile (updates local ledger evidence only)

Security invariants:
- Every tool delegates to the same :class:`runledger.service.RunService` used by the
  Python SDK and CLI. MCP invents no retry, approval, or target rules of its own.
- Never registers ``delivery``, ``ssh_only``, ``controlled``, or ``batch`` tools.
- Legacy experimental ``--allow-write delivery_submit`` degrades safely to read-only
  mode with a stderr warning instead of crashing or exposing write tools.
- Tools never leak raw Python tracebacks: ``RunServiceError`` maps to structured JSON
  errors and unexpected exceptions are reported as structured transport/internal errors.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from typing import Any, Optional

from mcp.server.mcpserver import MCPServer

from ..config import Config
from ..service import RunService, RunServiceError

SERVER_NAME = "run-ledger"

DEFAULT_TOOL_NAMES = (
    "rl_list",
    "rl_status",
    "rl_show_intent",
    "rl_doctor",
    "rl_preview_submit",
    "rl_preview_cancel",
)

WRITE_CAPABILITIES = {
    "submit": "rl_submit",
    "cancel": "rl_cancel",
    "reconcile": "rl_reconcile",
}

_SERVER_INSTRUCTIONS = (
    "Run Ledger MCP server. It is a job lifecycle ledger, not a workflow engine. "
    "Before calling rl_submit, you MUST call rl_preview_submit, show the full preview "
    "(script, workdir, resources, guarantees) to the user, and get the user's explicit approval. "
    "Pass only the returned approval_digest to rl_submit (it is persistent across processes and one-time). "
    "To set resource requirements in rl_preview_submit, pass structured fields in `resources` "
    "(partition, cpu, memory_gb, time_limit_min, account, gpu_count, gpu_type, qos, etc.). "
    "Never submit with raw scripts, never resubmit on SUBMISSION_UNKNOWN (call rl_reconcile or status first). "
    "Scheduler COMPLETED does not mean artifacts passed validation. "
    "Jobs returned with tracked_in_local_ledger=false were submitted outside this local ledger "
    "(e.g. plain SSH) and are reported from live Slurm queries."
)


def _package_version() -> str:
    from .. import __version__
    return __version__


SERVER_VERSION = _package_version()


def _to_json(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return json.dumps(value, ensure_ascii=True, default=str)


def _error_json(message: str, code: str = "error", details: Optional[dict] = None) -> str:
    payload = {"success": False, "error": code, "message": message}
    if details:
        payload.update(details)
    return _to_json(payload)


def _exception_json(exc: Exception) -> str:
    """把未预期的异常转为安全、结构化、不含 traceback 栈帧的 JSON 错误。"""
    if isinstance(exc, RunServiceError):
        return _error_json(exc.message, code=exc.code, details=exc.details)
    msg = str(exc).strip() or type(exc).__name__
    if len(msg) > 600:
        msg = msg[-600:]
    return _error_json(
        f"{type(exc).__name__}: {msg}",
        code="internal_error",
        details={"hint": "工具执行遇到未预期异常，未自动重试；请检查本地环境/网络或稍后重查状态。"},
    )


_RESOURCES_SUMMARY_KEY_ALIASES = {
    "partition": "partition", "p": "partition",
    "cpu": "cpu", "cpus": "cpu", "cpus_per_task": "cpu", "cpus-per-task": "cpu",
    "memory": "memory_gb", "mem": "memory_gb", "memory_gb": "memory_gb", "mem_gb": "memory_gb",
    "time": "time_limit_min", "time_limit": "time_limit_min", "time_limit_min": "time_limit_min",
    "account": "account", "a": "account",
    "qos": "qos", "q": "qos",
    "gpu": "gpu_count", "gpu_count": "gpu_count", "gpus": "gpu_count",
    "gpu_type": "gpu_type",
    "job_name": "job_name", "job-name": "job_name", "name": "job_name",
}


def _parse_legacy_resources_summary(text: str) -> dict[str, Any]:
    """兼容解析旧的自由文本 ``resources_summary``（仅限明确的 key=value 对），无法解析立即报错，绝不静默忽略。"""
    chunks = [c.strip() for c in re.split(r"[,;，；\n]+|\s{2,}", text.strip()) if c.strip()]
    if not chunks:
        return {}
    parsed: dict[str, Any] = {}
    for chunk in chunks:
        m = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_-]*)\s*=\s*(.+)", chunk)
        if not m:
            raise RunServiceError(
                f"resources_summary 片段 {chunk!r} 无法解析（已废弃的自由文本参数）。"
                "请改用结构化参数 resources，例如 {\"partition\": \"compute\", \"cpu\": 4, \"time_limit_min\": 30}",
                code="invalid_resources_summary",
                kind="usage",
            )
        raw_key, raw_val = m.group(1).lower(), m.group(2).strip()
        key = _RESOURCES_SUMMARY_KEY_ALIASES.get(raw_key)
        if key is None:
            raise RunServiceError(
                f"resources_summary 中的字段 {m.group(1)!r} 不受支持（请使用结构化 resources 参数并查看字段说明）",
                code="invalid_resources_summary",
                kind="usage",
            )
        if key in ("cpu", "gpu_count"):
            try:
                parsed[key] = int(raw_val)
            except ValueError as exc:
                raise RunServiceError(f"resources_summary 的 {key}={raw_val} 不是整数", code="invalid_resources_summary", kind="usage") from exc
        else:
            parsed[key] = raw_val
    return parsed


def _normalize_allow_write(allow_write: Optional[list[str]]) -> set[str]:
    enabled: set[str] = set()
    if not allow_write:
        return enabled
    for raw in allow_write:
        item = str(raw or "").strip()
        if not item:
            continue
        parts = [p.strip() for p in item.split(",") if p.strip()]
        for p in parts:
            if p in WRITE_CAPABILITIES:
                enabled.add(p)
            elif p == "delivery_submit":
                sys.stderr.write(
                    "[runledger-mcp] WARNING: '--allow-write delivery_submit' was an experimental "
                    "option from pre-0.1.0 unmerged work and is not supported. "
                    "MCP remains read-only/preview. To enable unified submission after explicit preview, "
                    "use '--allow-write submit' instead.\n"
                )
                sys.stderr.flush()
            else:
                raise ValueError(f"未知的 --allow-write 能力: {p!r}（可选: {sorted(WRITE_CAPABILITIES)}）")
    return enabled


def build_server(
    allow_write: Optional[list[str]] = None,
    *,
    config: Optional[Config] = None,
    service: Optional[RunService] = None,
) -> MCPServer:
    """Build the MCP server with the default L0/L1 tools and opted-in write tools."""
    enabled_writes = _normalize_allow_write(allow_write)
    svc = service if service is not None else RunService(config=config)

    server = MCPServer(
        SERVER_NAME,
        version=_package_version(),
        instructions=_SERVER_INSTRUCTIONS,
    )

    @server.tool(name="rl_list", description="List jobs currently in the cluster queue (including jobs not tracked in the local ledger, flagged with tracked_in_local_ledger=false). Read-only; never submits or cancels.")
    async def rl_list(cluster: str, limit: int = 50) -> str:
        if limit < 1 or limit > 100:
            return _error_json("limit 必须在 1 到 100 之间", code="invalid_argument")
        try:
            jobs = await asyncio.to_thread(svc.list_jobs, cluster=cluster, limit=limit)
            return _to_json(jobs)
        except Exception as exc:
            return _exception_json(exc)

    @server.tool(name="rl_status", description="Get status by Slurm job_id or attempt_id. Pass job_id for a numeric Slurm job id (works even if submitted via plain SSH outside RunLedger), or attempt_id for a tracked attempt UUID. Read-only.")
    async def rl_status(cluster: str, job_id: str = "", attempt_id: str = "") -> str:
        target = (attempt_id or job_id or "").strip()
        if not target:
            return _error_json("请提供 job_id 或 attempt_id", code="invalid_argument")
        try:
            return _to_json(await asyncio.to_thread(svc.status, target, cluster=cluster))
        except Exception as exc:
            return _exception_json(exc)

    @server.tool(name="rl_show_intent", description="Show a recorded attempt's lifecycle state and details by attempt_id (UUID) from the local ledger. Read-only.")
    async def rl_show_intent(cluster: str, attempt_id: str) -> str:
        if not attempt_id or not attempt_id.strip():
            return _error_json("attempt_id 不能为空", code="invalid_argument")
        try:
            data = await asyncio.to_thread(svc.status, attempt_id.strip(), cluster=cluster)
            if not data.get("tracked_in_local_ledger"):
                return _error_json(data.get("message") or "本机账本未找到该 attempt_id", code="not_found")
            return _to_json(data)
        except Exception as exc:
            return _exception_json(exc)

    @server.tool(
        name="rl_doctor",
        description=(
            "Layered health check for a cluster. With verify_remote=true (default) it actually connects via SSH "
            "to check remote agent and sbatch/squeue availability (ok=true reflects real remote reachability). "
            "With verify_remote=false it ONLY parses local config (ok=true + remote_verification='not_requested' "
            "does NOT mean the remote cluster is reachable). scheduler_acceptance is always 'not_observed' because "
            "doctor never submits a test job. Cluster profile defaults (default_partition/account) are reported in local_config."
        ),
    )
    async def rl_doctor(cluster: str, verify_remote: bool = True) -> str:
        try:
            report = await asyncio.to_thread(svc.doctor, cluster=cluster, verify_remote=verify_remote)
            report["version"] = _package_version()
            if report.get("ok") and isinstance(report.get("remote_verification"), dict):
                pong = report["remote_verification"]
                if pong.get("version") is not None:
                    report["helper_or_agent_version"] = pong.get("version")
            return _to_json(report)
        except Exception as exc:
            return _exception_json(exc)

    @server.tool(
        name="rl_preview_submit",
        description=(
            "Preview a submission plan WITHOUT submitting or connecting to the cluster. Provide job_script "
            "(+ optional workdir), OR spec_file (TOML path). Use the structured `resources` object to set or "
            "override Slurm resources that get written into the exact submitted script: "
            "partition (str, omit to use Slurm default partition or cluster profile default_partition), "
            "cpu (int, --cpus-per-task), memory_gb (number in GiB, or string like '8G'/'8192M'), "
            "time_limit_min (minutes int, or string like '30m'/'02:00:00'), account (str), qos (str), "
            "job_name (str), gpu_count (int), gpu_type (str), gres (str), nodelist (str). "
            "Returns the exact final job_script (with receipt wrapper), workdir, resources, guarantees, and an "
            "approval_digest valid across processes (24h default TTL). Show this preview to the user and get "
            "explicit approval before calling rl_submit. (Legacy resources_summary is deprecated.)"
        ),
    )
    async def rl_preview_submit(
        cluster: str,
        job_script: str = "",
        workdir: str = "",
        spec_file: str = "",
        resources: Optional[dict[str, Any]] = None,
        resources_summary: str = "",
    ) -> str:
        try:
            if resources is not None and resources_summary and resources_summary.strip():
                return _error_json(
                    "resources 与已废弃的 resources_summary 不能同时传入（请只使用结构化 resources）",
                    code="ambiguous_resources",
                )
            merged_resources: Optional[dict[str, Any]] = dict(resources) if isinstance(resources, dict) else None
            extra_warnings: list[str] = []
            if resources_summary and resources_summary.strip():
                merged_resources = _parse_legacy_resources_summary(resources_summary)
                extra_warnings.append(
                    "resources_summary 为已废弃兼容参数；请改用结构化 resources 对象（如 {\"partition\": ..., \"time_limit_min\": ...}）"
                )
            result = await asyncio.to_thread(
                svc.preview_submit,
                cluster=cluster,
                job_script=job_script or None,
                workdir=workdir or None,
                spec_file=spec_file or None,
                resources=merged_resources,
            )
            if extra_warnings:
                plan_warnings = list(result["preview"].get("warnings") or [])
                plan_warnings.extend(extra_warnings)
                result["preview"]["warnings"] = plan_warnings
            result["digest"] = result["approval_digest"]
            return _to_json(result)
        except Exception as exc:
            return _exception_json(exc)

    @server.tool(name="rl_preview_cancel", description="Preview canceling a Slurm job_id. Does NOT cancel anything. Returns an approval_digest to pass to rl_cancel after explicit user approval.")
    async def rl_preview_cancel(cluster: str, job_id: str) -> str:
        try:
            result = await asyncio.to_thread(svc.preview_cancel, job_id, cluster=cluster)
            result["digest"] = result["preview"]["digest"]
            return _to_json(result)
        except Exception as exc:
            return _exception_json(exc)

    if "submit" in enabled_writes:

        @server.tool(name="rl_submit", description="Submit ONLY an already previewed plan using its exact approval_digest from rl_preview_submit. You must have shown the preview to the user and received explicit user approval first. Never pass raw scripts here. On SUBMISSION_UNKNOWN, never retry; run reconcile/status instead.")
        async def rl_submit(cluster: str, approval_digest: str) -> str:
            if not approval_digest or not approval_digest.strip():
                return _error_json("rl_submit 只接受 approval_digest（请先调用 rl_preview_submit 获得预览并由用户批准）", code="approval_required")
            try:
                res = await asyncio.to_thread(
                    svc.submit,
                    approval_digest=approval_digest.strip(),
                    cluster=cluster,
                    caller="mcp",
                    enforce_approval=True,
                )
                return _to_json(res)
            except Exception as exc:
                return _exception_json(exc)

    if "cancel" in enabled_writes:

        @server.tool(name="rl_cancel", description="Cancel a Slurm job using the approval_digest from rl_preview_cancel after showing that cancel preview to the user and getting explicit approval.")
        async def rl_cancel(cluster: str, approval_digest: str, job_id: str = "") -> str:
            if not approval_digest or not approval_digest.strip():
                return _error_json("rl_cancel 需要 rl_preview_cancel 返回的 approval_digest", code="approval_required")
            try:
                res = await asyncio.to_thread(
                    svc.cancel,
                    job_id=job_id or None,
                    approval_digest=approval_digest.strip(),
                    cluster=cluster,
                    caller="mcp",
                    enforce_approval=True,
                )
                return _to_json(res)
            except Exception as exc:
                return _exception_json(exc)

    if "reconcile" in enabled_writes:

        @server.tool(name="rl_reconcile", description="Reconcile an attempt/job (by attempt_id, token, job_id, or intent_key) against scheduler queues and receipts, updating local ledger evidence. Never submits new jobs.")
        async def rl_reconcile(cluster: str, target: str) -> str:
            if not target or not target.strip():
                return _error_json("target 不能为空", code="invalid_argument")
            try:
                res = await asyncio.to_thread(svc.reconcile, target.strip(), cluster=cluster)
                return _to_json(res)
            except Exception as exc:
                return _exception_json(exc)

    return server


async def run_stdio(allow_write: Optional[list[str]] = None) -> None:
    server = build_server(allow_write=allow_write)
    await server.run_stdio_async()


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="runledger-mcp", description="Run Ledger MCP server (stdio)")
    parser.add_argument("--version", action="version", version=f"run-ledger-mcp {SERVER_VERSION}")
    parser.add_argument(
        "--allow-write",
        action="append",
        default=[],
        metavar="CAPABILITY",
        help="逐个启用写能力（可重复指定）：submit, cancel, reconcile。默认只读/预览。",
    )
    args = parser.parse_args(argv)
    try:
        asyncio.run(run_stdio(args.allow_write))
    except ValueError as exc:
        sys.stderr.write(f"[runledger-mcp] 启动参数错误: {exc}\n")
        raise SystemExit(4) from None


__all__ = ["build_server", "run_stdio", "main", "SERVER_NAME", "SERVER_VERSION", "DEFAULT_TOOL_NAMES", "WRITE_CAPABILITIES"]

"""Run Ledger MCP server — L0 read-only + L1 preview (v0.3.0).

Builds an :class:`mcp.server.mcpserver.MCPServer` that exposes the read
(L0) and preview (L1) tool layers of Run Ledger over MCP stdio. Write tools
(L2 reconcile/validate and L3 submit/cancel/resolve) are intentionally not
registered in this version — see ``docs/planning/16-mcp-concept-design.md``.

The server process runs on the caller's machine and reaches the cluster
through :class:`runledger.backends.ssh.SSHBackend`, which in turn drives the
authoritative helper on the cluster. The MCP server never reads or writes the
ledger itself.
"""

from __future__ import annotations

import threading
from typing import Optional

from mcp.server.mcpserver import MCPServer

from ..config import get_config
from .service import McpServiceError, RunLedgerService
from .tools.preview_tools import register_preview_tools
from .tools.read_tools import register_read_tools

SERVER_NAME = "run-ledger"
SERVER_VERSION = "0.3.0"

_SERVER_INSTRUCTIONS = (
    "Run Ledger MCP server (v0.3.0 — L0 read + L1 preview). "
    "L2/L3 write tools are not available in this version. "
    "NEVER call rl_submit or rl_cancel without first calling rl_preview_submit "
    "or rl_preview_cancel and showing the result to the user for explicit approval."
)


def build_server(allow_write: Optional[list[str]] = None) -> MCPServer:
    """Construct and wire the Run Ledger MCP server.

    Args:
        allow_write: Reserved for future L2/L3 gating. In v0.3.0 no write tools
            exist, so this argument is accepted for forward compatibility only
            and has no effect. Non-``None`` values are ignored.

    Returns:
        An ``MCPServer`` with the L0 and L1 tools registered.
    """
    # v0.3.0 ships no write tools, so allow_write cannot enable anything yet.
    server = MCPServer(
        SERVER_NAME,
        version=SERVER_VERSION,
        instructions=_SERVER_INSTRUCTIONS,
    )

    # One service (and therefore one SSH backend + DigestStore) per cluster,
    # for the lifetime of this server instance.  Re-using the instance is what
    # lets a digest minted by rl_preview_* survive to be consumed by a later
    # write tool.  The cache is per build_server() call, so independently built
    # servers (and tests) never share approvals.
    services: dict[str, RunLedgerService] = {}
    services_lock = threading.Lock()

    def service_factory(cluster_name: str) -> RunLedgerService:
        service = services.get(cluster_name)
        if service is not None:
            return service
        with services_lock:
            service = services.get(cluster_name)
            if service is None:
                cfg = get_config()
                cluster = cfg.get_cluster(cluster_name)
                service = RunLedgerService(cluster_name, cluster)
                services[cluster_name] = service
            return service

    register_read_tools(server, service_factory)
    register_preview_tools(server, service_factory)

    return server


async def run_stdio() -> None:
    """Run the MCP server over stdio until the transport closes."""
    server = build_server()
    await server.run_stdio_async()


def main() -> None:
    """Console entry point for ``runledger-mcp`` (stdio transport)."""
    import argparse
    import asyncio

    parser = argparse.ArgumentParser(
        prog="runledger-mcp",
        description="Run Ledger MCP server (stdio)",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"run-ledger-mcp {SERVER_VERSION}",
    )
    parser.parse_args()
    asyncio.run(run_stdio())


# Re-exported for callers that need to catch service-layer errors.
__all__ = ["build_server", "run_stdio", "main", "McpServiceError"]

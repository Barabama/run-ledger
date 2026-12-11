"""
Run Ledger MCP server package.

Submodules (see docs/planning/16-mcp-concept-design.md):

* ``digest_store`` - in-process, TTL-bound, one-time approval digests.
* ``server``       - FastMCP application entry (not yet implemented).

This package's ``__init__`` must not import optional dependencies (the
``mcp`` SDK), so that stdlib-only helpers such as :mod:`runledger.mcp.digest_store`
can be imported on machines without the ``mcp`` extra installed.
"""

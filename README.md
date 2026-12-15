# Run Ledger

Traceable Slurm job lifecycle management for Python scientific computing and AI agents.

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Development Status: Pre-Alpha](https://img.shields.io/badge/status-pre--alpha-orange.svg)](#current-status)

## What it is

- A **thin, traceable lifecycle layer** on top of Slurm: intent → submission → state → recovery → artifact acceptance.
- **Idempotent submission**: the same logical computation (command + workdir + input manifest) never silently runs twice.
- **Recoverable by construction**: if `sbatch` succeeds but the SSH connection drops, the attempt can be reconciled by its job comment without needing `sacct`.
- **Framework-agnostic**: no dependency on ASE, pymatgen, VASP, or Quantum ESPRESSO; the core is standard library only.
- **Agent-friendly**: an MCP server (read + preview layers) lets Claude Desktop and other MCP clients inspect jobs safely.

## What it is NOT

- Not a workflow/DAG engine — it does not orchestrate multi-job pipelines.
- Not a scheduler and not a replacement for `sbatch` / `squeue` / `scancel`.
- Not a web portal or multi-cluster manager — configured clusters are reached over SSH from the client machine.
- Not production-ready: pre-alpha, and the MCP layer currently has no write tools.

## Current status

**v0.0.2 reliability fixes verified; pre-alpha.** The data model, SQLite-backed local ledger, in-memory Slurm simulator, CLI, and SSH backend are in place. The MCP server ships L0 (read-only) and L1 (preview) tools only. Write tooling and the cluster-side SQLite ledger are scheduled for v0.4.0. See the [v0.0.2 review, acceptance record and remaining recovery risks](docs/development/v0.0.2-todolist.md).

## Quick install

Requires **Python 3.11+** and a POSIX shell for the cluster helper.

```bash
git clone <this-repo>
cd run-ledger
python -m venv .venv
.venv/Scripts/activate        # Windows
pip install -e ".[dev,mcp]"
python -m pytest
```

For the MCP server, install the extra: `pip install -e ".[mcp]"`.

The default suite is offline. With only `.[dev]` installed, run
`python -m pytest --ignore=tests/test_mcp.py`. To inspect real cluster tests
without executing them, use `python -m pytest --collect-only tests/test_canary.py`.
These tests access SSH and may submit and cancel real jobs. Only after separate
approval of the targets and resource budget, select the intended test by node ID
and supply both `--canary` and `--canary-target NAME` for each marked target
(`429pro`, `B5070`, or both `429pro` and `429e` for the alias check).
Do not set these options globally. Unmarked targets are never enabled implicitly.

## Agent Installation Guide

If you're asking an AI agent to install Run Ledger:

### For development (CLI + testing)

```bash
pip install -e ".[dev]"
```

### For MCP server integration

```bash
pip install -e ".[mcp]"
```

This installs `runledger-mcp` as a CLI command that exposes the MCP tools.

### Common installation prompts for agents

Use any of these exact phrases when requesting installation:

- `pip install -e ".[dev]"` - for development with testing
- `pip install -e ".[mcp]"` - for MCP server integration
- `pip install run-ledger` - for production use from PyPI (when available)

### Troubleshooting

- **"No module named 'runledger'"**: Ensure you're in the project directory and ran `pip install -e .`
- **"No module named 'tomllib'"**: Requires Python 3.11+ (use `import tomllib` not `import toml`)
- **SSH connection failures**: Configure `~/.runledger/credentials.toml` with cluster access

## 5-minute quickstart

No SSH or real Slurm needed — `FakeSlurmBackend` simulates `sbatch` / `squeue`
in memory, including delay, rejection, unknown outcome, and job disappearance.

```python
import tempfile
from pathlib import Path

from runledger import Artifact, Intent, ResourceSpec
from runledger.backends.fake_slurm import FakeSlurmBackend
from runledger.ledger import SlurmJobManagerLedger

with tempfile.TemporaryDirectory() as tmp:
    backend = FakeSlurmBackend(latency_sec=0.0)
    ledger = SlurmJobManagerLedger(str(Path(tmp) / "ledger.db"), backend)

    intent = Intent(
        command="pw.x < pwscf.in > pwscf.out 2>&1",
        workdir="/nfs_hdd/2025/example/job123",
        input_manifest={"pwscf.in": "sha256:placeholder"},
        expected_artifacts=[Artifact(name="pwscf_out", path_pattern="pwscf.out")],
    )
    resources = ResourceSpec(
        cpu=4, memory_gb=16, time_limit_min=120,
        partition="partCPU", job_name="demo-qe",
    )

    script = Path(tmp) / "job.sh"
    script.write_text("#!/bin/bash\necho hello\n", encoding="utf-8")

    result = ledger.submit(intent, resources, str(script))
    print(result.state.value, result.job_id)      # -> queued 1000

    recon = ledger.reconcile(intent.intent_key())
    print(recon.matched, recon.job_id)            # -> 1 1000
```

A runnable version is in `examples/basic_submit.py`.

## CLI

| Command | Group | What it does |
|---|---|---|
| `runledger status <target>` | read | Slurm/attempt status for an attempt id, intent key, or job id |
| `runledger list` | read | List intents and attempts |
| `runledger show <intent_key>` | read | Show the full intent and its attempt history |
| `runledger logs <attempt_id>` | read | Tail a job's log |
| `runledger artifacts <attempt_id>` | read | List expected artifacts and acceptance state |
| `runledger validate <attempt_id>` | read | Run artifact acceptance checks |
| `runledger collect` | read | Collect finished job artifacts |
| `runledger doctor` | read | Connectivity and helper self-check |
| `runledger submit <spec.toml> [--yes]` | write | Preview the selected cluster and spec, or execute with `--yes` |
| `runledger cancel <target>` | write | Cancel a job |
| `runledger reconcile <target>` | write | Reconcile a `SUBMISSION_UNKNOWN` attempt by token |
| `runledger resolve <attempt_id> --state <STATE>` | write | Manually resolve an ambiguous attempt |
| `runledger config init\|check\|list` | config | Create, validate, or list cluster configs |
| `runledger watch <job_id>... [--interval] [--timeout]` | watch | Poll jobs until a terminal state |

v0.0.2 wires `status`, `doctor`, `submit`, `cancel`, `reconcile`, `watch`, and
`config`. The remaining commands are declared in the CLI command registry but are
not yet implemented.

For `submit`, `cancel` and `reconcile`, specify `--cluster NAME` before or after
the command, or set an explicit `default` in the configuration. Submission also
accepts `[cluster].name` in TOML. Conflicting selections stop before SSH starts.
The structured example is preview-only. Execution requires top-level `job_script`
and `attempt_token` (UUID). Forced reruns are disabled in this development version.

New profiles use `helper_ledger.json` for the remote helper. The local Python
ledger uses SQLite (`ledger.db`). Back up existing files before changing paths.
If the new path finds an old JSON `ledger.db`, it can replay recorded tokens but
cannot append new ones there. Ambiguous or unreadable histories block submission.
After an uncertain submission, retain the token and reconcile before retrying.

## MCP tools

`runledger-mcp` exposes six tools over stdio. The server process runs on the
client machine and drives the cluster's helper through `SSHBackend`; it never
reads or writes the ledger itself.

| Tool | Layer | Purpose |
|---|---|---|
| `rl_list` | L0 | List recent Slurm jobs (job id, state, name, partition) |
| `rl_status` | L0 | Current Slurm status of one `job_id` |
| `rl_show_intent` | L0 | Recorded attempt state for an `attempt_id` |
| `rl_doctor` | L0 | SSH connectivity and helper health check |
| `rl_preview_submit` | L1 | Build a submission preview and approval digest; does not submit |
| `rl_preview_cancel` | L1 | Build a cancellation preview and approval digest; does not cancel |

Preview tools return a one-time digest with a 15-minute TTL. A digest is an
approval primitive, not an authorization: the agent must show the preview to
the user and receive explicit confirmation before any future write tool may
consume it.

### Wiring into an MCP client

```json
{
  "mcpServers": {
    "run-ledger": {
      "command": "runledger-mcp",
      "args": []
    }
  }
}
```

Place this block in Claude Desktop's config (`claude_desktop_config.json`) or
your client's equivalent, with the environment that has the package installed.
Tool calls take an explicit `cluster` name, resolved against
`~/.runledger/credentials.toml` (override the directory with `RUNLEDGER_CONFIG_DIR`).

## Architecture

A Windows client runs the CLI or MCP server, which shells out to the system
`ssh` client to reach the `429pro` login node; there, a long-lived helper
process owns the authoritative ledger and invokes `sbatch` / `squeue` /
`scancel`. The client is therefore stateless with respect to job state, and the
helper — not the client — is the single writer of the ledger. Only normalized
JSON crosses the SSH boundary.

## Roadmap

- **v0.4.0**
  - Add the `rl_submit` write tool (L3) with digest verification on the helper side.
  - Fix the MCP `DigestStore` singleton bug (the service creates a per-call store
    instead of the shared singleton). Currently harmless because no write tool exists.
  - Move the cluster-side ledger from a JSON file with a file lock to SQLite.
- **Later**: `rl_reconcile` / `rl_validate` tools, `rl_cancel`, full audit log,
  artifact collection.

## Contributing

Issues and pull requests are welcome. Before submitting:

1. `pip install -e ".[dev,mcp]"` and run `python -m pytest` for the full offline suite.
2. Keep the core stdlib-only; new runtime dependencies need a clear justification.
3. Add tests for new behavior — the fake Slurm backend exists so tests run without a cluster.

Please keep commits focused and describe the Slurm behavior being covered.

## License

MIT. See `LICENSE`.

# Critic Review: Run Ledger Deficiencies and Improvement Roadmap

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

**Date:** 2026-12-11  
**Author:** Advisor (GPT-6.2 Astra)  
**Context:** P0b combat run (3 agents, batch1 73078-73105 + batch2 73106-73133 = 56 jobs)

---

## Executive Summary

Run Ledger survived its first major combat test but revealed critical deficiencies in three dimensions:

1. **Combat failures**: Multi-agent concurrency broke ledger linkage, causing duplicate batch discovery
2. **Portability gaps**: Windows gbk encoding broke UTF-8 JSON responses, sacct absence required custom recovery
3. **New-user experience**: No install story, manual scp deployment, unclear MCP permissions

This review documents these findings and recommends a prioritized improvement roadmap.

---

## 1. Combat Failures

### 1.1 Multi-Agent Duplicate Submission (CRITICAL)

**Evidence:** Three agents each submitted the same 28 configurations → 56 jobs total (batch1 rejected, batch2 adopted).

**Root cause:** Intent key dedupe only works within a single ledger process. Each agent instantiated its own `SSHBackend` with separate `SQLite` ledger, so intent dedupe failed across processes.

**Fix direction:**
- Option A (recommended): Central authority ledger on 429pro; all agents connect to same SQLite
- Option B: Client-side intent dedupe with global lock (more complex, error-prone)

**Status:** Documented as known defect; scheduled for Phase-2

---

### 1.2 Missing Completion Evidence Chain (HIGH)

**Evidence:** `MinJobAge=300s` on 429pro/B5070 means completed jobs disappear from `squeue` quickly. No webhook/event subscription exists.

**Root cause:** No receipt mechanism implemented. Jobs vanish from `squeue` before watcher can query, and `sacct` unavailable.

**Fix direction:**
- Receipts: `sbatch --export=...` with trap EXIT in job script
- Watch-mode: Polling with state-change filtering (implemented, see Section 3)

**Status:** Partially addressed via watch-mode; receipts remain for Phase-2

---

### 1.3 attempt_token="" in Batch2 (MEDIUM)

**Evidence:** All 28 batch2 jobs have `attempt_token=""` in Ledger.

**Root cause:** Multi-agent concurrency broke token generation/linkage.

**Fix direction:** See 1.1

**Status:** Documented as known defect; scheduled for Phase-2

---

## 2. Portability Gaps

### 2.1 Windows gbk Encoding (CRITICAL)

**Evidence:** `subprocess.run(..., text=True)` on Windows used `gbk` encoding, breaking UTF-8 JSON from remote helper.

**Root cause:** No explicit `encoding='utf-8'` parameter in `subprocess.run` calls.

**Fix:** `encoding="utf-8", errors="replace"` added to all `subprocess.run` calls in `ssh.py`.

**Status:** FIXED in Phase-1

---

### 2.2 sacct Absence on 429pro/B5070 (MEDIUM)

**Evidence:** `sacct` not installed on 429pro/B5070; `MinJobAge=300s` causes completed jobs to disappear.

**Root cause:** Cluster configuration; no `slurmdbd` daemon running.

**Fix direction:**
- With sacct: Query history directly via `sacct --state=COMPLETED`
- Without sacct: Use Ledger + squeue, mark "not in squeue" as `SUBMISSION_UNKNOWN`

**Status:** Design implemented; test coverage pending

---

### 2.3 No pip Install Story (MEDIUM)

**Evidence:** Package manually `scp`'d to `/tmp/...`; helper needs `PYTHONPATH` injection.

**Root cause:** No `pyproject.toml` publish configuration; no README install instructions.

**Fix direction:**
- `pyproject.toml` with proper `[project]` metadata
- `README.md` with `pip install run-ledger` instructions
- Optional: GitHub releases with pre-built wheels

**Status:** PLANNED for Phase-1

---

## 3. New-User Experience

### 3.1 MCP Permissions Unclear (HIGH)

**Evidence:** User `APPROVAL_DENIED` SSH interactive session; unclear what read/write permissions are needed.

**Root cause:** No documentation of MCP server capabilities or permission matrix.

**Fix direction:**
- `docs/permissions.md`: Read vs write operations table
- `docs/architecture.md`: Trust boundaries and escalation paths
- `helper.py`: Command/workdir/manifest in ledger for provenance

**Status:** PLANNED for Phase-1

---

### 3.2 Documentation Gaps (HIGH)

**Evidence:** No onboarding guide for new users or cluster admins.

**Root cause:** Documentation focused on development, not adoption.

**Fix direction:**
- `docs/onboarding.md`: New user checklist (install, configure SSH, test cluster)
- `docs/cluster-admin.md`: Cluster admin checklist (enable sacct, configure firewall)
- `docs/examples/`: Template scripts for common workloads

**Status:** PLANNED for Phase-1

---

### 3.3 Agent Protocol Not Documented (MEDIUM)

**Evidence:** Three agents given same configs without coordination.

**Root cause:** No documented agent protocol or coordination mechanism.

**Fix direction:**
- `docs/agent-protocol.md`: How agents should interact with Run Ledger
- `docs/coordination.md`: Intent dedupe, locking, conflict resolution
- MCP read-only vs write operations separated

**Status:** PLANNED for Phase-1

---

## 4. Improvement Roadmap

### Phase-1 (q1 2027): Production-Ready

| Priority | Task | Impact | Risk |
|----------|------|--------|------|
| P0 | Fix MCP permission docs | High | Low |
| P0 | Add pip install story | High | Low |
| P1 | Document agent protocol | High | Low |
| P1 | Add sacct support to helper | Medium | Medium |
| P2 | Watch-mode with sacct-aware design | Medium | Medium |

### Phase-2 (q2 2027): Multi-Agent Support

| Priority | Task | Impact | Risk |
|----------|------|--------|------|
| P0 | Central authority ledger | High | Medium |
| P1 | Intent dedupe across processes | High | Medium |
| P1 | Token generation protocol | Medium | Low |
| P2 | Receipt mechanism with trap EXIT | Medium | Medium |

### Phase-3 (q3 2027): Observability & Scale

| Priority | Task | Impact | Risk |
|----------|------|--------|------|
| P0 | Job state web UI (optional) | Low | Medium |
| P1 | Metrics export (Prometheus) | Medium | Low |
| P2 | Batch submit optimization | Medium | High |

---

## 5. Recommendations

### 5.1 Architecture Decisions

| Decision | Recommendation | Rationale |
|----------|----------------|-----------|
| Ledger location | Keep on 429pro (Option B) | Single source of truth; NFS shared |
| Token dedupe | Client-side intent hash + ledger row-level lock | Simple; works for single-agent |
| sacct dependency | Optional: fallback to squeue + ledger | Maximizes compatibility |
| watch-mode | Polling with state-change filtering | No webhook/event infrastructure |

### 5.2 Testing Strategy

| Test type | Coverage | Tool |
|-----------|----------|------|
| Unit tests | 106 passing | pytest |
| Fault injection | 5 scenarios | fake_slurm.py |
| SSH encoding | Windows gbk → UTF-8 | test_ssh_backend.py |
| Watch-mode | 10 scenarios | test_watcher.py |
| Multi-agent | NOT YET TESTED | TODO |

### 5.3 Known Limitations

| Limitation | Workaround |
|------------|------------|
| No sacct on 429pro/B5070 | Manual reconciliation; MinJobAge=300s |
| Multi-agent duplicate submission | Single-agent use only for now |
| No webhook/event subscription | Polling with watch-mode |
| Manual scp deployment | pip install once published |

---

## 6. Appendix: Combat Run Summary

### 6.1 Jobs Submitted

| Batch | Job IDs | Count | Status |
|-------|---------|-------|--------|
| batch1 | 73078-73105 | 28 | Rejected (reference) |
| batch2 | 73106-73133 | 28 | Adopted (official) |

### 6.2 Provenance Verified

- Model SHA256: `a522eb7f59c7879963d41586528f4980baf33e086c94aa92e3eafdeccad3be47`
- Model head: `omat_pbe`
- CUDA: true
- GPU: Tesla V100-SXM2-16GB on 429pro
- torch: 2.8.0+cu128
- ase: 3.27.0
- phonopy: 4.13.0
- mace-torch: 0.3.14

### 6.3 Results

| Element | Supercell | Atoms | V0_eq (Å³) | Relax steps | q-converged |
|---------|-----------|-------|------------|-------------|-------------|
| BCC_Nb | 4×4×4 | 128 | 36.5053 | 0 | q=20 |
| HCP_Ti | 4×4×3 | 96 | 34.558 | 3 | q=12 |
| HCP_Zr | 4×4×3 | 96 | 46.927 | 2 | q=12 |

All jobs: `n_modes_below_neg_0.1_THz=0` (no imaginary modes).

---

## 7. Conclusion

Run Ledger demonstrated resilience under combat conditions but revealed critical gaps in multi-agent coordination, completion evidence, and user onboarding. The recommended improvements prioritize:

1. **MCP permission documentation** - Immediate user-facing impact
2. **Install story** - Reduces barrier to entry
3. **Central authority ledger** - Solves multi-agent duplicate submission
4. **Receipt mechanism** - Eliminates reliance on MinJobAge

With these fixes, Run Ledger can transition from "proof of concept" to "production-ready".

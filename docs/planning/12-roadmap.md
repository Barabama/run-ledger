# 12 实施路线

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## Phase 0：Audit（已完成；分支同步后补充复核）

- 阅读 ht-vasp SlurmJobManager（Gitee `origin/master` 4822c83 / GitHub master 6002f2a / 两个已同步特性分支）。
- 确认 GitHub master 与特性分支包含同一 574 行 Slurm manager；Gitee master 较旧，不含 Ledger；核对 Ledger、幂等测试及恢复边界。
- 检查同类项目（submitit / simple-slurm / PySlurm / slurm-mcp / slurmly / hpc-connect）。
- 形成需求（01）与设计文档（02–13）。
- **产出**：docs/planning/00–13。
- 分支复核后将本地 ht-vasp `master` 快进到 GitHub `6002f2a` 并改为跟踪 `github/master`；未推送到 Gitee。
- Run Ledger 的 MIT 与公开仓库已获批准；公开仓库已建，但尚无远端提交。Phase 1 代码未在本次续接中启动。

## Phase 1：Core extraction（纯本地，无集群操作）

目标：`run-ledger` 包（导入名 `runledger`），stdlib-only，完整单测。

| 任务 | 说明 | 验收 |
|---|---|---|
| 1.1 项目骨架 | pyproject.toml、src/runledger/、tests/ | U12 |
| 1.2 数据模型 | Intent / Attempt / ResourceSpec / Receipt / SubmissionResult（05） | U01–U07, U14 |
| 1.3 fingerprint | intent_key / resource_fingerprint / execution_fingerprint | U02–U06 |
| 1.4 job.sh 生成 | 模板 + shlex.join + receipt | U08–U09 |
| 1.5 Ledger (SQLite) | schema + BEGIN IMMEDIATE + audit_log | SP01–SP02 |
| 1.6 FakeTransport + fake-slurm | 内存版 Slurm 状态机 | M01–M14, F01–F14 |
| 1.7 lifecycle 派生 | attempt×slurm×artifact → lifecycle_state | U11 |

**里程碑 M1**：全部 Unit + Mock + Fake 测试通过；无 ASE/pymatgen/PySlurm 依赖。

## Phase 2：CLI + SSH + Helper（首次需要集群部署，需批准）

| 任务 | 说明 | 验收 |
|---|---|---|
| 2.1 helper（429pro） | `runledger-helper`，NDJSON RPC，SQLite Ledger | S02 |
| 2.2 SSHTransport | 系统 ssh.exe，BatchMode | M06, S01 |
| 2.3 CLI | 07 §1 全部只读命令 + submit/cancel/reconcile（dry-run 默认） | A01–A06 |
| 2.4 submit 事务 | 预占 attempt → sbatch → 状态回写 | F05–F08, S04 |
| 2.5 reconcile | squeue %k 匹配 attempt_token | F14, A06 |
| 2.6 部署 | helper 安装到 /nfs_hdd/2025/gaominliang/.runledger/bin/（需批准） | doctor 通过 |
| 2.7 ht-vasp compat 层 | SlurmConfig / SlurmJobManager 适配 | R01–R06 |

**里程碑 M2**：A01–A06 人工验收通过；ht-vasp 旧调用点无回归。

## Phase 3：Agent interfaces（需批准后开放 MCP 写操作）

| 任务 | 说明 |
|---|---|
| 3.1 MCP server（只读 L0+L1） | rl_status/list/show_intent/doctor/preview_submit |
| 3.2 digest 审批缓存（helper 端） | TTL 15 min 一次性 |
| 3.3 L2 工具 | rl_reconcile / rl_validate |
| 3.4 L3 工具（白名单逐个开） | rl_submit / rl_cancel / rl_resolve |
| 3.5 rl-skill.md 发布 | 随包 + python -m runledger.skills |
| 3.6 Agent E2E | A07 |

**里程碑 M3**：Agent 完成一次受审批的真实提交。

## Phase 4：后续扩展（不承诺时间）

- collect_artifacts（结果下载、0.2）
- PySlurm optional adapter（独立包，GPL 隔离，按 23.11.x 配对版本）
- job array 支持（array_id 维度）
- PBS backend（Transport/Scheduler 抽象已预留）
- 资源用量统计（seff 不可用时的替代）
- canary 验证：--comment 持久性、429e /nfs_hdd 访问、GPU 分配权限

## 版本发布计划

| 版本 | 内容 | 依赖 |
|---|---|---|
| 0.0.1 | Phase 1 core（内部，PyPI 不发） | M1 |
| 0.1.0 | CLI + SSH + helper（内部使用；代码托管于已批准的公开 GitHub 仓库，不发 PyPI） | M2 |
| 0.2.0 | MCP 只读 + skill（内部） | M3 前半 |
| 0.3.0 | MCP 写操作（白名单默认关） | M3 |
| 0.4.0 | collect_artifacts、array | — |
| 1.0.0 | API 稳定承诺，公开 PyPI（名称待定，runledger 已被占用） | 长期运行无 P0 缺陷 |

## 原则（全程不变）

- 不为进度牺牲幂等、恢复、provenance。
- 每个 Phase 结束才能进入下一个；M2 开始的任何集群操作需用户逐项批准。
- UNKNOWN 事实（13 文档）在进入对应 Phase 前必须先验证。

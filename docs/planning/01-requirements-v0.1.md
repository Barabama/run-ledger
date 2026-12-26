# 01 需求文档 v0.1（PRD）

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 产品定位
Run Ledger 不是工作流引擎，不是 atomate2/AiiDA 的替代品；不认识 ASE/pymatgen/VASP/QE/LAMMPS。
它只回答：**这是什么命令、在哪执行、要什么资源、现在是什么状态、预期产物是否通过验收，以及历史上尝试过几次。**

## 用户画像
1. ASE / pymatgen 用户，以及自写 Python/Fortran DFT 脚本的科研人员；
2. VASP、QE、CP2K、ABINIT、LAMMPS、MLIP 训练/推理用户；
3. 在 Windows 本地通过 SSH 使用远端 Slurm 的研究者；
4. 通过 AI Agent 生成输入、提交、监控、收敛检查、归档的用户。

## 典型场景
- S1 Agent 生成 QE 输入 → preview → 人批准 → submit → 轮询 → 校验 → 归档。
- S2 SSH 在 sbatch 返回时断开 → 之后 `reconcile` 判断作业是否存在，**绝不盲目重提**。
- S3 作业 Slurm COMPLETED 但输出缺 `JOB DONE.` → artifact=INVALID，不记为成功。
- S4 同一 intent 被多个 Agent 并发提交 → 只产生一个 attempt。
- S5 TIMEOUT 后按策略加时长重试 → 新 attempt，历史保留。
- S6 旧 ht-vasp 脚本继续 `SlurmJobManager().submit_command(...)` 不受影响。

## Goals（v0.1）
- G1 Intent 幂等提交 + attempt 历史（不可覆盖）。
- G2 提交结果未知时的安全恢复（SUBMISSION_UNKNOWN + reconcile）。
- G3 Slurm 状态与 Artifact 验收状态**分开存储**。
- G4 Python API + CLI（独立可用）+ MCP（薄封装）+ Agent Skill 文档。
- G5 Transport（local/ssh）与 Scheduler（slurm）解耦。
- G6 核心仅依赖标准库；无 Docker/远程 DB/云服务。
- G7 fake Slurm 可覆盖绝大多数测试。
- G8 提供 ht-vasp 兼容层，不破坏现有调用。

## Non-goals
- 不做工作流 DAG 引擎、不做结果科学解析、不做数据库服务、不做跨集群调度（B5070/B5071 独立）。
- 不内置任何科学软件 checker（只提供接口，checker 由适配器包提供）。
- 不在 MVP 引入 PySlurm / PBS。
- 不暴露任意 shell 的 MCP 工具。

## MVP 范围（v0.1 → 0.2）
| 能力 | 0.1 | 0.2 | 0.3 |
|---|---|---|---|
| 数据模型/指纹/状态机 | ✔ | | |
| SQLite ledger + fake Slurm | ✔ | | |
| Local Slurm CLI 适配器（429pro 上） | ✔ | | |
| 幂等提交 / reconcile / retry policy | ✔ | | |
| 作业端回执（started/exit receipt） | ✔ | | |
| Artifact checker 接口 + 基础文件/hash 检查 | ✔ | | |
| CLI（JSON 输出） | ✔ | | |
| SSH transport + 429pro helper | | ✔ | |
| 日志/产物收集 | | ✔ | |
| array / dependency | | ✔（dependency）| array 增强 |
| MCP server（只读→写）| | | ✔ |
| Agent Skill | | | ✔ |

## 未来功能
PySlurm 只读适配器、PBS adapter、更多资源统计、旧 ledger 批量导入、可选 Web 只读查看。

## 约束与硬规则
- 普通 CPU 任务默认 `nodelist=None`；nodelist 仅用于确需固定节点。**缺 nodelist 不是重写理由**（现有已支持）。
- 非登录 shell 批处理脚本首行：`source /usr/share/modules/init/bash`（可配置于 ClusterProfile）。
- 无 Docker。权威工作区 `/nfs_hdd/2025/gaominliang`，软件 `/nfs_ssd/softwares`。
- 429 不依赖 sacct；不得假设 `--comment` 可靠，须经批准的 canary 验证。
- 安全：不读/不存 SSH 私钥、密码、token。

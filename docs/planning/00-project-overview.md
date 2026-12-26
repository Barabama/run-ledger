# 00 项目概览与执行摘要

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

> 状态：Phase 0 审查产物；补充核对 ht-vasp GitHub 分支（2026-12-07）。未改动 ht-vasp 生产代码或集群。
> 项目名：**Run Ledger**（旧名 Slurm Job Manager；文档中凡出现 SlurmJobManager 均指 ht-vasp 现有类名，不是新项目名）。

## 一句话定位

面向 Python 科学计算生态和 AI Agent 的轻量、可追溯 Slurm 作业**生命周期**管理工具：
记录"一个计算意图（Intent）被尝试了几次、每次提交是否确认、Slurm 现在怎样、科学产物是否验收通过"。

## 执行摘要（对应任务书第 12 节 10 项）

1. **是否值得独立化**：值得，但"抽取"只覆盖薄薄一层。真正有价值的 A/B/C 三个差异化能力（intent 幂等、reconciliation、artifact 验收）在现有代码里要么是雏形、要么缺失，需要**新建生命周期核心**，而不是搬运。
2. **多少真正通用**：
   - 本机 `D:/Documents/Projects/ht-vasp` 的 `master` 已从 Gitee 快进到 GitHub `master`：HEAD `6002f2a`，跟踪 `github/master`。Gitee `origin/master` 仍留在 `4822c83`；该版本 manager 315 行，没有 Ledger/Intent。
   - GitHub `master` 的 `htvasp/slurm/manager.py` 为 574 行，包含 JSON Ledger、`submit_intent`、`reconcile_ledger`、`find_jobs_by_intent` 和 artifact marker。新建的本地 `feat-dfpt-qha`（`c2c968a`）与 `feat-tb2j-sqs`（`0786b7c`）也包含同一版 Slurm manager；SQS 分支主要增加工作流入口测试，而非新的通用 Ledger 实现。
   - Gitee 与 GitHub 历史有共同祖先 `4822c83`；GitHub `master` 比 Gitee `origin/master` 多 118 个提交。来源关系已由 Git 图核实，不再是 UNKNOWN。
3. **最关键技术债**：
   - GitHub manager 用参数数组调用 `sbatch`（没有 `shell=True`），但仍把拼接后的命令交给 `--wrap` 的 shell 执行；`sbatch` 非零退出会返回 `None`，被 `submit_intent` 持久化为 `failed`，没有区分明确拒绝和提交结果未知。
   - `fcntl.flock` 仅 POSIX，Windows 客户端无法持锁；NFS 上 flock 语义 UNKNOWN。
   - 整文件 JSON 重写（planned→submitting 两次全量重写），无查询/迁移能力。
   - 依赖 `sacct`/comment 恢复，而 429 **没有 accounting**（见下）。
   - GitHub master 已有 Slurm 幂等测试（mock/fake，不触碰真实 Slurm）；仍使用 `--wrap`，且缺 `--parsable`、作业脚本、数组、account、通用 GRES 和环境导出能力。
   - Windows 本机运行 Slurm 测试时，Ledger 路径因 `fcntl` 不可用而失败；工作流入口测试还因当前 Python 环境缺少 `pymatgen` 无法导入。
   - Artifact marker 只验证"身份字段相等"，不是科学验收。
4. **Ledger**：不建议在新项目中继续用整文件 JSON 作为权威存储。第一版推荐 **429pro 本地 ext4 上的 SQLite（仅由 429pro 上的 helper 访问）**，旧 JSON 只提供只读导入。
5. **Local/SSH 架构**：推荐方案 B——429pro 上安装受控 `runledger` helper，持有权威 Ledger 与 Slurm 交互；Windows 经 SSH 调用其 JSON 子命令。理由见 08。
6. **PySlurm**：MVP 不需要。GPL-2.0-only、需匹配 Slurm 头文件/共享库（429 为 23.11.4 → 需 pyslurm 23.11.x），仅留作可选只读适配器。
7. **最小依赖**：核心 = 仅标准库（`sqlite3`、`subprocess`、`json`、`hashlib`、`argparse`）。extras：`mcp`（MCP SDK）、`ssh`（可选，默认直接调系统 `ssh.exe`）、`pydantic` 不引入（用 dataclass + 手写校验）。
8. **推荐 MVP**：Core 数据模型 + SQLite ledger + Fake Slurm + 本地 Slurm CLI 适配器 + 幂等提交 + SUBMISSION_UNKNOWN 处理 + 作业端回执 + artifact checker 接口 + CLI；SSH helper 作为 0.2。MCP 写操作最后开放。
9. **主要风险**：429 无 sacct 且 `MinJobAge=300`；`--comment` 可查询性 UNKNOWN；helper 部署/版本漂移；PyPI 名称冲突（`runledger` 已被占用）。
10. **需你批准的决策**：MIT 许可证和公开仓库已获批准；`Barabama/run-ledger` 已创建并设为本地 remote `origin`。远端目前无 refs；规划文档仍是本地未提交内容。其余待决与环境验证见 13-open-decisions.md。Phase 1 实作尚未开始。

## 已核实的 429 事实（只读 SSH，2026-12-07）

| 项 | 值 |
|---|---|
| 访问 | `ssh mcmf429@10.144.144.1`（BatchMode 成功；主机名 429pro；未读私钥） |
| Slurm | 23.11.4（slurm-wlm），ClusterName=cluster，SlurmctldHost=429pro |
| 命令 | /usr/bin/{sbatch,squeue,sacct,scontrol,scancel} |
| 调度 | select/cons_tres，CR_CORE_MEMORY，CR_ONE_TASK_PER_CORE |
| 分区 | partCPU*（默认）、partGPU，均含 429e,429pro，MaxTime/DefaultTime 无限制 |
| 429pro | 64 CPU，RealMemory 128000 MB（≈125 GiB），gres gpu:v100:2 |
| 429e | 48 CPU，RealMemory 192000 MB（Slurm 报 187.50G，即 GiB 口径；"192 GiB"不准确），gres gpu:v100:2 |
| **Accounting** | `AccountingStorageType=(null)`；`sacct` 返回 "Slurm accounting storage is disabled"；sacctmgr 不可用 |
| **MinJobAge** | 300 s——结束作业在 squeue/scontrol 中约 5 分钟后消失 |
| modules | `/usr/share/modules/init/bash` 与 `/etc/profile.d/modules.sh` 都存在 |
| 文件系统 | `/nfs_hdd`、`/nfs_ssd` 在 429pro 上是本机 ext4（429e 是否经 NFS 看到：UNKNOWN） |
| GPU | 配置了 GRES；当前账号能否实际分配：**未证明**（需批准的 canary） |

**含义**：没有 sacct 兜底，作业结束约 5 分钟后 Slurm 侧不再留证据。"查不到作业" ≠ "未提交" ≠ "已完成"。Run Ledger 必须自己持久化证据（提交意图、token、作业端回执）。

本地：Windows，Python 3.12.11，OpenSSH_10.3p1（System32\OpenSSH 与 Git\usr\bin 各一份 ssh/scp/sftp）；`~/.ssh/config` 无 Host 条目（认证方式细节未读取、未验证）。

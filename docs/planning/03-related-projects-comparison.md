# 03 相关项目比较

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

> 查询日期：2026-12-07。方法：PyPI、GitHub README、许可证文件（已下载或 raw 下载）。未核实项等标注 UNKNOWN。

## 0. 名称占用检查（PyPI，2026-12-07）

| 名称 | PyPI 状态 | 备注 |
|---|---|---|
| `slurm-job-manager` | 404 | 可能可用 |
| `run-ledger` | 404 | 可能可用 |
| `runledger` | **200（已占用）** | 0.0.1（2016-01-29），作者 Ezequiel Molini，项目 runledger.io / github.com/runledger/Runledger（personal finance tool），MIT；与本项目无关 |
| `slurm-ledger` | 404 | 可能可用 |

**重要**：PyPI 404 ≠ 品牌无冲突、≠ 名称一定可注册（可能保留、可能被其他生态占用）。建议最终选名前在 GitHub、GitLab、Gitee 搜索；向 PyPI 试注册前核实 `pip install <name>` 是否干净安装。

## 1. Facebook Submitit

- 仓库：https://github.com/facebookincubator/submitit
- PyPI：submitit 1.5.4（查询日期版本，可能更新）
- 许可证：MIT
- Python：≥3.8
- 最近提交：UNKNOWN（GitHub API 限流，未 clone）
- 依赖：cloudpickle, typing_extensions（轻量）
- 定位：Python 函数级 Slurm 包装，`executor.submit(func, *args)`，auto-requeue，seamless local/slurm 切换
- 能力：
  - ✔ 完整 Slurm 资源参数（`--cpus-per-task`/`--mem`/`--nodes`/`--gres` 等）
  - ✔ Local executor（fake 模式）
  - ✔ Job arrays（`executor.map_array`）
  - ✔ Dependencies（`after`/`afterany`）
  - ✔ Retry on failure（auto-requeue）
  - **不提供** Intent fingerprint / Ledger / Reconciliation / Artifact validation
  - 状态查询：`job.state`，依赖 sacct（429 无 accounting → 有限可用）
- 借鉴：`LocalExecutor` fake Slurm 设计；cloudpickle 序列化 Python 函数；自动 requeue 机制
- 不适合照搬：以 Python 函数为中心（Run Ledger 是命令为中心）；无 Intent 语义；无 Artifact 验收；依赖 sacct

## 2. slurmly

- PyPI：slurmly 0.5.0（2024-10-14，18 个月前）
- 许可证：MIT
- Python：≥3.11
- 仓库：UNKNOWN（PyPI 未列 Project-URL；pip show 也未列；可能在私有仓库或未发布）
- 依赖：asyncssh, pydantic, PyYAML
- 维护状态：UNKNOWN（PyPI 有版本，但无法核实活跃度）
- 定位（根据名称推测）：可能是异步 SSH Slurm 客户端
- 能力：UNKNOWN（无 README/文档可核查）
- 借鉴：asyncssh 可选方案
- 不适合照搬：无法评估（无文档）

## 3. hpc-connect

- PyPI：hpc-connect 26.12.2（YY.MM.patch 版本号；2026-12-02，4 天前）
- 许可证：UNKNOWN（PyPI 未列 License 字段）
- 仓库：UNKNOWN（PyPI 未列）
- 依赖：UNKNOWN（PyPI 页面未显示 Requires）
- 能力：UNKNOWN
- 评估：无法借鉴（无文档、无许可证信息）

## 4. simple-slurm

- 仓库：https://github.com/amq92/simple_slurm
- PyPI：simple-slurm 0.3.6（2024-02-14，22 个月前）
- 许可证：**AGPL-3.0**（传染性强；不得依赖/复制代码）
- Python：≥3.6
- 最近提交：UNKNOWN（未 clone）
- 依赖：仅标准库
- 定位：轻量 sbatch 包装器，`Slurm(...).sbatch(cmd)`
- 能力：
  - ✔ 完整 Slurm 参数（memory/cpus_per_task/gres/nodes/...）
  - ✔ Job arrays（`--array`）
  - ✔ Dependencies（`add_arguments('--dependency=...')`）
  - ✔ Local Slurm CLI（subprocess 调用）
  - **不提供** SSH / Intent / Ledger / Reconciliation / Artifact
- 借鉴：API 设计简洁；参数映射清晰
- 不适合照搬：AGPL-3.0（强传染）；无生命周期管理

## 5. PySlurm

- 仓库：https://github.com/PySlurm/pyslurm
- PyPI：pyslurm 26.5.0（2026-05，半年前；版本号对应 Slurm YY.MM.x）
- 许可证：**GPL-2.0-only**（传染性，不兼容 MIT/Apache-2.0）
- Python：≥3.6
- Slurm：pyslurm 23.11.x 对应 Slurm 23.11.x（严格配对）
- 依赖：Cython，需 Slurm 开发头文件（slurm/slurm.h）和共享库（libslurm.so）
- 定位：Slurm C API 的 Python 绑定（本地 libslurm 调用，非 CLI 包装）
- 能力：
  - ✔ 丰富查询（节点/分区/作业/QOS/账户/预留/许可证）
  - ✔ 创建/更新/取消作业（`pyslurm.job().submit_batch_job`）
  - **不提供** Intent / Ledger / Artifact / Transport（只能在 Slurm 控制节点本地使用）
- 借鉴：可作为可选只读适配器，查询节点/分区详情
- 不适合 MVP：GPL-2.0、需编译环境、版本严格配对、429 上未安装（需用户批准才能安装/测试）

## 6. sahuno/slurm-mcp

- 仓库：https://github.com/sahuno/slurm-mcp
- PyPI：slurm-mcp 0.0.1（2025-01-16，10.5 个月前）
- 许可证：MIT（GitHub）
- Python：≥3.10
- 最近提交：UNKNOWN（README 中 clone URL 写错为 `ahunos/slurm-mcp`，可能笔误）
- 依赖：mcp, asyncssh
- 定位：MCP server，工具 `{submit_job, check_status, cancel_job, list_jobs}`（4 个）
- 能力：
  - ✔ MCP 接口
  - ✔ SSH（asyncssh）
  - **不提供** Intent / Ledger / Reconciliation / Artifact / Approval / Dry-run
  - **安全**：暴露任意 shell（`submit_job` 直接传 script）
- 借鉴：MCP 工具设计参考
- 不适合照搬：无审批机制；无生命周期管理；PyPI `slurm-mcp` 是否与 GitHub `sahuno/slurm-mcp` 同一项目 **未核实**

## 7. SciMate-AI/HPC-Skills

- 仓库：https://github.com/SciMate-AI/HPC-Skills
- 许可证：UNKNOWN（无 LICENSE 文件）
- 定位：Agent Skill 文档库（类似本项目将要编写的 Skill），包含 `slurm-submit` / `hpc-mpi` / `hpc-vasp` 等
- 内容：SKILL.md 格式，提供 prompt / 参考资料 / 示例
- 借鉴：Skill 文档结构、触发词设计、VASP/QE/LAMMPS 场景描述
- 不适合照搬：不是代码库；无许可证

## 8. 现有 ht-vasp SlurmJobManager

见 02-existing-htvasp-audit.md。

## 比较矩阵

| 能力 | submitit | simple-slurm | PySlurm | sahuno/slurm-mcp | ht-vasp(B) | Run Ledger 目标 |
|---|---|---|---|---|---|---|
| 完整 Slurm 资源参数 | ✔ | ✔ | ✔ | 部分 | 部分 | ✔ |
| Local Slurm CLI | ✔ | ✔ | — | — | ✔ | ✔ |
| SSH remote | — | — | — | ✔ | — | ✔ |
| PySlurm API | — | — | ✔ | — | — | 可选 |
| Job arrays | ✔ | ✔ | ✔ | — | — | 0.3 |
| Dependencies | ✔ | ✔ | ✔ | — | ✔ | 0.2 |
| Intent fingerprint | — | — | — | — | 部分 | ✔ |
| Idempotency | — | — | — | — | 部分 | ✔ |
| Reconciliation | — | — | — | — | ✔ | ✔（增强） |
| Artifact validation | — | — | — | — | marker 雏形 | ✔（接口+插件） |
| Ledger/Provenance | — | — | — | — | JSON+flock | SQLite |
| Retry policy | auto-requeue | — | — | — | 手动 | ✔ |
| MCP | — | — | — | ✔ | — | 0.3 |
| CLI | ✔（辅助） | — | — | — | — | ✔ |
| Agent Skill | — | — | — | — | — | ✔（HPC-Skills 为独立参考） |
| Fake/mock Slurm | ✔ | — | — | — | — | ✔ |
| 许可证 | MIT | AGPL-3.0 | GPL-2.0 | MIT | UNKNOWN | 待定（建议 MIT/Apache-2.0） |
| 依赖复杂度 | 低 | 低 | **高**（编译） | 中 | 低 | **极低**（stdlib） |

## 差异化价值

Run Ledger 填补的空白：

1. **Intent 语义 + 生命周期**：没有任何项目将"科学计算任务意图"作为一等公民，追踪从 planned → submitted → artifact_valid 的完整历史。
2. **安全 Reconciliation**：ht-vasp 有雏形，但 Run Ledger 要做提交三态（accepted/rejected/**unknown**）+ 作业端回执。
3. **Artifact 验收与 Slurm 状态解耦**：COMPLETED ≠ 科学成功；插件式 checker（QE/VASP/LAMMPS）。
4. **Agent-first**：MCP + Skill + 审批 + 预览 + dry-run，所有项目中最完整。
5. **轻量 + 通用**：stdlib 核心 + 不认识任何科学软件 → 适用 ASE/pymatgen/自写脚本/MLIP/...

## 结论

| 项目 | 借鉴 | 不照搬理由 |
|---|---|---|
| submitit | LocalExecutor、auto-requeue | 函数中心非命令中心；依赖 sacct |
| simple-slurm | API 简洁 | AGPL-3.0 |
| PySlurm | 可选查询适配器 | GPL-2.0；需编译；非 MVP |
| sahuno/slurm-mcp | MCP 接口 | 无审批；无生命周期 |
| HPC-Skills | Skill 文档结构 | 非代码 |
| ht-vasp | Intent + reconcile 雏形 | 429 无 sacct；marker 非验收；B 来源不明 |

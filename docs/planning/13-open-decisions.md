# 13 未解决决策与待验证事项

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 说明

本文档记录所有当前 UNKNOWN 的事实和尚未做出的设计决策。进入对应 Phase 前必须先解决相关条目，或明确接受不确定性并记录理由。

---

## 1. 集群环境 UNKNOWN

| ID | 问题 | 验证方法 | 阻塞 Phase |
|---|---|---|---|
| E01 | `--comment` 在 squeue 中是否持续可见直至 MinJobAge 结束 | Canary 2026-12-11 提交作业 73077，comment 持续可见；已验证 | 已解决 |
| E02 | 429e 能否读写 /nfs_hdd/2025/gaominliang | SSH 到 429e，ls 该路径 | 2.6 |
| E03 | helper 在 429pro 上可用的 Python 3 版本 | `ssh 429pro python3 --version` | 2.1 |
| E04 | 账号是否能分配 partGPU GPU 资源 | Canary 2026-12-11 无 GPU 作业；需用户批准后测试 | A03 验收 |
| E05 | Gitee ht-vasp 与 GitHub Barabama/ht-vasp 是否共享历史 | 已核实：共同祖先 `c6671c4`；三个分支的 manager.py 和幂等测试完全一致 | 已解决 |
| E06 | 429pro / 429e 上 `~/.ssh/config` Host 别名配置状态 | `ssh 429pro hostname` 返回 429pro，`ssh 429e hostname` 返回 429e；已验证 | 已解决 |

---

## 2. 名称与发布 UNKNOWN

| ID | 问题 | 状态 | 阻塞 |
|---|---|---|---|
| N01 | PyPI `runledger` 已被占用（财务工具）——最终发布名称 | 用户已决定：发布名 `run-ledger`，导入名 `runledger`；`pyproject.toml` 已改。可注册性 `UNKNOWN`（查到 404 不代表可注册），正式发布前需验证 | 1.0.0 |
| N02 | `run-ledger` / `slurm-job-manager` / `slurm-ledger` 注册状态 | 均返回 404，不代表可用；`run-ledger` 已选定，发布前需 `pip install` 与 PyPI 命名规则验证 | 1.0.0 |
| N03 | GitHub 仓库创建：是否公开，何时公开 | 远端 `Barabama/run-ledger` 已创建并连接本地 remote；`git ls-remote` 尚未验证 refs，状态 `UNKNOWN`；发布内容前需审阅并提交 | 1.0.0 |
| D-AC | `expected_artifacts` 是否参与 `intent_key` | 用户已批准：移出 key，只按 attempt 记录；验收口径变化时重新验收、不重提。代码、测试、05 文档已同步 | 已解决 |
| N04 | License 选择 | 用户已选择 MIT；`LICENSE` 文件已在工作树中（未提交） | 已解决 |

---

## 3. 设计待决

| ID | 问题 | 当前倾向 | 需用户批准 |
|---|---|---|---|
| D01 | intent_salt 是否作为 API 一等公民暴露，还是仅作高级选项 | 仅高级选项，默认无 salt | 否，可内部决定 |
| D02 | 多集群 Ledger：单 SQLite 还是每集群一个 | 每集群一个（`~/.runledger/<cluster>/ledger.db`），路径隔离更安全 | 否 |
| D03 | RetryPolicy 默认值：retry_on=() 意味着默认不自动重试——是否要加 NODE_FAIL？ | 保守：默认 retry_on=()；用户在 spec 里选 | 否 |
| D04 | rl_submit 是否允许 Agent 在 MCP 外（纯 Python API）调用写操作 | 允许（Python API 不强制 digest），CLI/MCP 层才强制审批 | 否 |
| D05 | collect_artifacts 下载目录结构（按 attempt_id 还是 intent_key+timestamp） | 未决定 | 0.4.0 |
| D06 | ht-vasp 使用的 JSON Ledger（GitHub 版本）是否需要导入迁移 | 本地 Gitee checkout 无 Ledger；GitHub 版有，但本机无此文件——暂不设计迁移 | 如发现迁移需求再议 |
| D07 | helper 部署路径：~/ 还是 /nfs_hdd/2025/gaominliang/ | /nfs_hdd/2025/gaominliang/.runledger/（与 Ledger 同目录）；但 429e 能否访问 NFS 待 E02 确认 | 2.6 |
| D08 | MCP server 运行位置：Windows 本地还是 429pro 上 | Windows 本地（客户端侧）；429pro 侧只跑 helper；若未来需要无头 Agent 可考虑 429pro MCP | 否（暂定） |
| D09 | DigestStore 单例 vs 每次 service 实例化新建 | **已知 Bug，v0.4+ 修复**：`runledger/mcp/service.py:275` 创建 `self._digest_store = DigestStore()`（每次工具调用新建实例）；`server.py:54–57` `service_factory` 每次调用 `RunLedgerService` → 每次调用新建 `DigestStore`，导致跨调用的 digest 存储不共享。v0.3.0 无 L3 写工具，不影响当前功能。修复：`service.py:275` 改为 `get_digest_store()`（`digest_store.py:263–274` 已有双重检查锁单例）。 | 否（v0.4.0 修复） |

---

## 3.5 advisor 已审查（具体模型未核实），用户待批准

本次审查记录于会话 m00392，5 条修正：

1. **旧 key 描述**：旧版 `intent_key` 包含配置指纹（其中含 `time_limit`），**不含提交时间戳**；此前文档写作"含提交时间"，已更正。
2. **Receipt 分工**：comment 用于找回 Job ID；started/exited receipt 记录开始和退出；Artifact 检查判断产物是否有效。三者互补，receipt 不覆盖 Slurm 状态。
3. **GitHub 仓库状态**：`N03` 从"已完成"改为 `UNKNOWN`；`git ls-remote` 尚未验证远端 refs。
4. **分支差异**：`E05` 已更新为 commit 和 blob 核对结果；三个分支的 manager.py 和幂等测试完全一致。
5. **`05-core-data-model.md`**：第 0 节原则 3 和第 9 节"相同算法"行已按 v2 契约统一；Receipt 分工说明已添加。

**待用户批准：** 修改 05 和 13 后，注册为"advisor 已审查（具体模型未核实），用户待批准"。

---

## 4. 阻塞 Phase 1 的前置决策

以下条目必须在开始 Phase 1 编码前得到确认：

| 条目 | 状态 |
|---|---|
| N04 License 选择 | **已决策：MIT**；`LICENSE` 文件已在工作树中（未提交） |
| N03 是否创建 GitHub 仓库 | **待批准：远端已创建并连接，但 `git ls-remote` 尚未验证；Phase 1 前需确认** |
| D03 RetryPolicy 默认（可内部定） | 可暂时 retry_on=() |

其余条目不阻塞 Phase 1。

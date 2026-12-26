# RunLedger · Agent 工作入口

RunLedger 是 Slurm 作业生命周期账本，不是工作流引擎。核心问题是：作业是否提交、是否完成、产物是否通过验收，以及现在能否重试。核心仅用 Python 3.11+ 标准库，MCP 是可选依赖。

## 新会话先读

1. [v0.1.0 整合整改与交接清单](docs/development/v0.1.0-consolidation.md) 与 [Canary 推广与配置发布记录](docs/development/canary-rollout.md)（记录四集群 `429pro`/`B5070`/`scnet`/`fznet` 实测结果、全局 `~/.runledger/credentials.toml` 与 Magpie 共享配置）共同描述当前交付状态与实测边界；[架构文档](docs/architecture.md) 与 [README](README.md) 描述当前生效的统一架构（`RunService` + `SubmissionPlan` + 可插拔网关）。
2. [数据契约](docs/planning/05-core-data-model.md) 顶部「v0.1.0 实现与 v2 契约对照」说明 `intent_key`、审批凭据 `approval_grants` 与账本归属；`docs/planning/00`~`18` 是历史提案，不是授权。
3. [v0.0.2 交接记录](docs/development/v0.0.2-todolist.md) 与 [v0.0.1 评审](docs/reviews/v0.0.1-code-review.md) 为固定历史记录，保持原样，执行进度只写当前清单。

## 架构与兼容边界（v0.1.0）

- Python SDK、CLI、MCP 统一委托 `runledger.service.RunService`，不各自发明重试、审批或目标路由规则；不要为单个科研场景或单个请求新开专用工具/子命令/policy 口子，个案暴露的通用缺陷修回通用模块。
- 集群 `mode` 为 `ssh`（默认，远端缓存零依赖 agent，账本在本机 SQLite）、`helper`（远端常驻 helper JSON RPC）或 `local`（本机 Slurm）。用户或其他 Agent 可能用裸 SSH 绕过 RunLedger 提交：查询必须把非本账本作业如实展示（`tracked_in_local_ledger=False`），绝不能把本机账本没记录报成 `NOT_SUBMITTED`。
- 提交结果未知（`SUBMISSION_UNKNOWN`）或需要对账（`NEEDS_RECONCILE`）时先对账，禁止盲目重投；退出码 0 / `COMPLETED` 不等于产物验收通过，非零退出或执行失败不能被同名残留产物覆盖为成功。
- 旧 Python 入口（`SlurmJobManagerLedger.submit` 等、`SlurmConfig`、`DigestStore`、`RunLedgerService`、`mcp.tools` 注册器）在 0.1.x 保留并发出含 `0.2.x` 的 `DeprecationWarning`，兼容到 0.2.x 才移除；新代码一律使用 `RunService` / `SubmissionPlan`。

## 开工边界

- 先运行 `git status -sb`、`git worktree list`、`git log -1 --oneline`。保留他人改动；若已有分支或工作树，先核实，不重复创建。
- 不把任务清单视为创建分支、提交、推送、合并、发布或访问真实集群的授权。多 Agent 并行时分配互不冲突的写入范围，指定一人整合共享文件与任务状态。
- 未经单独批准不连接实际集群、提交或取消作业、迁移现有账本。测试使用临时目录、FakeSlurm 和模拟传输；不要把真实用户配置、账本、脚本内容或凭据写入仓库。

## 离线验证

**禁止运行裸 `pytest`。** `-m 'not canary'` 不足以隔离整个真实集群模块。必须用：

```sh
python -m pytest --ignore=tests/test_canary.py -m 'not integration and not canary' -ra
```

完整离线套件在 `mcp` 已安装时包含 MCP 测试，未安装 `mcp` 时 `tests/test_mcp.py` 通过 `pytest.importorskip` 自动跳过（报告中需明确注明缺测 MCP）。Windows 跳过部分 POSIX shim 测试，需 Linux/WSL 补测。真实 Canary 默认严格 skip，开关不等于用户授权，未经用户明确批准绝不连接真实集群。

## 变更与交接

- 测试只断言用户可感知的外部行为（stdout/JSON、退出码、调度器 sbatch/scancel 调用次数、账本可见记录与状态、跨进程幂等与防重），不死扣私有属性或内部调用细节。
- 每项通用修复先补离线复现，再验证调度器调用数、历史记录和返回语义。关联 `RL-xxx`，记录已跑与未跑的检查、提交 SHA、下一步及待决事项。历史评审与 `v0.0.2-todolist.md` 保持原样，执行进度只写 `docs/development/v0.1.0-consolidation.md`。

# RunLedger · Agent 工作入口

RunLedger 是 Slurm 作业生命周期账本，不是工作流引擎。核心问题是：作业是否提交、是否完成、产物是否通过验收，以及现在能否重试。核心仅用 Python 3.11+ 标准库，MCP 是可选依赖。

## 新会话先读

1. [v0.0.2 验收与交接记录](docs/development/v0.0.2-todolist.md) 固定阶段状态、实测边界与残余风险；v0.0.2 已在 `main` 完成。启动新任务时按 [后续开发路线](docs/planning/18-development-roadmap.md) 核实依赖，不根据旧会话推断开发授权。独立集群 Helper 部署和作业结束后的账本终态同步尚未实现。
2. [v0.0.1 评审](docs/reviews/v0.0.1-code-review.md) 固定在 `d3bb554`，保存离线复现、测试边界和 P0/P1/P2 编号，不代表问题已修复。
3. [架构草案](docs/planning/17-architecture-refactoring.md) 与 [开发路线](docs/planning/18-development-roadmap.md) 是提案，不是授权。核对 [数据契约](docs/planning/05-core-data-model.md)、[未决事项](docs/planning/13-open-decisions.md) 与当前代码；冲突时明确记录，不静默改语义。

## 开工边界

- 先运行 `git status -sb`、`git worktree list`、`git log -1 --oneline`。保留他人改动；若已有分支或工作树，先核实，不重复创建。
- 不把任务清单视为创建分支、提交、推送、合并、发布或访问真实集群的授权。多 Agent 并行时分配互不冲突的写入范围，指定一人整合共享文件与任务状态。
- 未经单独批准不连接实际集群、提交或取消作业、迁移现有账本。测试使用临时目录、FakeSlurm 和模拟传输；不要把真实用户配置、账本、脚本内容或凭据写入仓库。

## 离线验证

**确认 RL-004 完成前，不直接运行裸 `pytest`。** `-m 'not canary'` 不足以隔离整个真实集群模块。用下列命令，具体平台和上次结果见评审。只改文档时检查链接、任务映射、`git diff --check` 即可。

```sh
python -m pytest --ignore=tests/test_canary.py -m 'not integration and not canary' -ra
```

在 `d3bb554`，完整离线套件需同时安装 `dev`、`mcp` extras；只有核心开发依赖时另加 `--ignore=tests/test_mcp.py`，明确注明缺测。Windows 跳过 POSIX shim，需 Linux/WSL 补测。真实 Canary 的开关不等于用户授权。

## 变更与交接

- 提交结果未知时先对账，禁止盲目重投。读不懂的账本不能视为空库；调度器完成不能替代产物验收。兼容已有 Python 入口，不让 CLI/MCP 各自发明重试规则。
- 每项修复先补离线复现，再验证调度器调用数、历史记录和返回语义。关联 `RL-xxx`，记录已跑与未跑的检查、提交 SHA、下一步及待决事项。历史评审保持原样，执行进度只写当前清单。

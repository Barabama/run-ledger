# 07 CLI 与 MCP 工具设计

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 原则

- CLI 是人的接口，MCP 是 Agent 的接口，两者共用同一核心 API（`runledger.client`），不重复实现业务逻辑。
- 所有写操作（submit/cancel/resolve）默认 `--dry-run` 预览；执行需显式 `--yes`。
- MCP 写操作必须绑定审批令牌（preview digest），不接受裸 `confirm=true`。

## 1. CLI 命令表（`runledger`）

### 1.1 只读

| 命令 | 功能 | 关键参数 |
|---|---|---|
| `runledger status <attempt_id\|intent_key\|job_id>` | 查单个作业：lifecycle_state + slurm_state + artifact | `--json` |
| `runledger list` | 列 intents/attempts | `--state active\|needs-reconcile\|finished\|all`，`--label k=v`，`--limit` |
| `runledger show <intent_key>` | intent 详情：canonical payload、所有 attempts、resources 差异 | `--json` |
| `runledger logs <attempt_id>` | 拉取 stdout/stderr 尾部 | `--tail N`（默认 200 行） |
| `runledger artifacts <attempt_id>` | 列出 expected artifacts + 验收状态 | |
| `runledger validate <attempt_id>` | 运行 artifact 验收（只在远端执行 checker） | |
| `runledger collect <attempt_id>` | 下载产物到本地（0.2） | `--dest` |
| `runledger doctor` | 环境自检：SSH 连通、helper 版本、ledger 可写、squeue 可用 | |

### 1.2 写操作（默认 dry-run）

| 命令 | 功能 | 关键参数 |
|---|---|---|
| `runledger submit <spec.toml>` | 提交（spec 即 submit_intent 的序列化） | `--dry-run`（默认）→ 打印 job.sh + fingerprint；`--yes` 执行；`--force --reason "..."` |
| `runledger cancel <job_id\|attempt_id>` | scancel | `--yes` |
| `runledger reconcile [attempt_id]` | 查询 SUBMISSION_UNKNOWN | `--all` |
| `runledger resolve <attempt_id> --as not-submitted\|lost --reason "..."` | 人工裁决 | `--yes`（不可逆，写审计日志） |

### 1.3 配置

| 命令 | 功能 |
|---|---|
| `runledger config init` | 生成 `~/.runledger/clusters.toml` 模板 |
| `runledger config check` | 校验 profile 完整性（ssh_host 是否在 ~/.ssh/config 等） |

退出码约定：0 成功；1 业务失败（REJECTED 等）；2 传输失败（SSH 不通）；3 NEEDS_RECONCILE（需人工）；4 参数/配置错误。

## 2. MCP 工具表（`runledger-mcp`）

### 2.1 只读工具（Phase 3 早期开放）

| 工具 | 输入 | 输出 |
|---|---|---|
| `rl_status` | attempt_id / intent_key / job_id 任一 | lifecycle_state、slurm_state、job_id、exit_code、artifact 摘要 |
| `rl_list` | state 过滤、label 过滤、limit | 摘要列表（≤50 条 + has_more） |
| `rl_show_intent` | intent_key | canonical payload、attempts 历史 |
| `rl_doctor` | — | 环境体检结果 |
| `rl_preview_submit` | 完整 spec | **digest、job.sh 全文、fingerprint、幂等判定**（existing？），不落 attempt |

### 2.2 写工具（Phase 3 后期，逐个开放）

| 工具 | 输入 | 前置条件 |
|---|---|---|
| `rl_submit` | spec + `approval_digest` | digest 必须等于最近一次 `rl_preview_submit` 返回的 digest（服务端缓存，TTL 15 min，一次性使用） |
| `rl_cancel` | job_id + `approval_digest` | 同上；`rl_preview_cancel` 返回预览 |
| `rl_reconcile` | attempt_id 或 `all` | 只读性质（查询+更新 ledger），不需 digest |
| `rl_validate` | attempt_id | 同上 |
| `rl_resolve` | attempt_id, as, reason | 需 digest + reason 必填 |

### 2.3 审批协议

```
Agent: rl_preview_submit(spec)  →  {digest, job_sh, existing, warnings}
人:   查看 digest 对应的预览（CLI 也可打印同一 digest）
Agent: rl_submit(spec, approval_digest)
MCP:  校验 digest 匹配 + 未用过 + TTL 内 → 执行
```

- digest = sha256(canonical spec + cluster + action)。
- 审批绑定三元组：**动作 + 集群 + spec 摘要**，缺一不可。
- MCP server 启动配置声明 `--allow-write=rl_submit,rl_cancel` 白名单，默认全只读。
- 所有写操作进 `audit_log` 表（谁、何时、digest、结果）。

## 3. CLI/MCP 输出规范

- `--json` 与 MCP 输出共用同一 schema（`runledger.schema`）。
- lifecycle_state 是唯一面向人的状态词（见 05 §4.2.1），不暴露内部三态细节。
- 时间一律 ISO 8601 UTC；远端路径原样输出，不做 Windows 转换。

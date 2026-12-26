# 09 安全模型与审批设计

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 威胁模型边界

Run Ledger 的安全目标不是对抗恶意攻击者，而是防止**意外破坏**和**越权自动化**：

1. Agent 在无人监督下提交/取消作业；
2. Agent 把代码注入到远端 job script（quote injection）；
3. Ledger 数据被并发写坏；
4. SSH 凭据泄露到代码/日志；
5. 误操作不可追溯（谁在何时做了什么）。

## 1. 凭据与连接安全

- **不保存**密码、私钥、passphrase；`ssh -o BatchMode=yes` 仅依赖系统 ssh-agent / ~/.ssh/config。
- `clusters.toml` 只存 ssh Host 别名，不存 IP+用户名组合（用户名在 ssh config 中维护）。
- Ledger 文件权限 0600（helper 创建时设置）。
- 日志中**永不**记录环境变量值、env_setup 中的 token、完整命令行中的密钥参数（只记录 fingerprint）。

## 2. 命令注入防护

- 不使用 `sbatch --wrap`（04 已决策）。
- job.sh 由模板生成，command 通过 `shlex.join` 或原样字符串嵌入，配合 heredoc 边界：
  - 列表形式 command（推荐）：`shlex.join(argv)` 后写入。
  - 字符串形式 command：原样嵌入 job.sh，但 job.sh 由 Run Ledger 写入 `.runledger/<attempt_id>/job.sh`，文件属主为提交用户，不通过 shell 二次解析。
- **不做**通用命令过滤（Run Ledger 不理解科学命令语义；白名单属于上层框架职责）。
- Receipt heredoc 使用 `<<'RECEIPT'`（quoted delimiter，无变量展开），command 段之外不插入用户输入。

## 3. 并发安全

- Ledger 唯一写者是 429pro 上的 helper（04 决策 D2）。
- 所有写事务 `BEGIN IMMEDIATE`；单条 insert/update 原子提交。
- attempt 预占（SUBMISSION_PENDING + attempt_token）在调用 sbatch **之前** COMMIT——崩溃后可由 reconcile 找回（05 §7）。
- Windows 客户端崩溃不影响 Ledger 一致性（它只是 SSH 客户端）。

## 4. MCP 写权限分级

| 级别 | 工具 | 开放时机 |
|---|---|---|
| L0 只读 | rl_status / rl_list / rl_show_intent / rl_doctor | Phase 3 初 |
| L1 预览 | rl_preview_submit / rl_preview_cancel | Phase 3 初（无副作用，不落 attempt） |
| L2 查询写 | rl_reconcile / rl_validate | Phase 3 中（更新 ledger 状态，不改作业） |
| L3 写 | rl_submit / rl_cancel / rl_resolve | Phase 3 末，逐工具开放，需白名单 |

MCP server 启动参数 `--allow-write=...` 控制白名单；未列出则 403。默认（无参数）全只读。

## 5. 审批协议（digest 绑定）

1. `rl_preview_submit(spec)` 返回 `{digest, job_sh, existing, warnings}`；digest = sha256(canonical_spec + cluster + "submit")。
2. digest 存 helper 端内存缓存（TTL 15 min，一次性消费）。
3. `rl_submit(spec, approval_digest)`：helper 校验 digest 存在、未用、TTL 内、spec 一致 → 执行；否则 `APPROVAL_INVALID`。
4. 同一 digest 只能消费一次 → 重放无效。
5. CLI 对应流程：`runledger submit spec.toml --dry-run` 打印 digest；`--yes --approval-digest <d>`。

审批语义：**digest 绑定的是"在集群 X 上以 spec Y 执行动作 Z"**，不是"我同意继续"。spec 变一个字符 digest 就变。

## 6. resolve 的人工裁决

- `rl_resolve(attempt_id, as, reason)` 是唯一能覆盖 UNKNOWN 状态的人工通道。
- reason 必填（≥10 字符），写入 audit_log。
- 不可逆：NOT_SUBMITTED / LOST 一旦写入，该 attempt 不再参与幂等判定（新 submit 走新 attempt）。

## 7. 审计

`audit_log` 表（每次写操作一行）：

| 字段 | 说明 |
|---|---|
| id, ts | 时间戳 UTC |
| actor | "cli:<user>" / "mcp:<session>" / "helper:reconcile" |
| action | submit / cancel / resolve / reconcile / validate |
| attempt_id / job_id | 关联对象 |
| approval_digest | L3 操作必填 |
| outcome | ok / error:code |

## 8. Skill / Agent 侧约束（与 10 呼应）

- Agent Skill 明确要求：提交前必须 rl_preview_submit 并向用户展示 job.sh 与 digest；用户口头确认 ≠ approval_digest，digest 必须由用户在 CLI/界面输入或由用户在 MCP 客户端确认。
- Agent 不得自行调用 resolve，除非用户在当前对话明确指示。

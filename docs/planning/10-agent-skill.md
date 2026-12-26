# 10 Agent Skill 设计

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. Skill 的定位

Run Ledger Agent Skill（简称 rl-skill）是一套给 AI Agent 读的**行为指南**，不是运行库。它告诉 Agent：

- 什么时候用 rl_preview_submit，什么时候用 rl_submit；
- 如何解读 lifecycle_state；
- 什么情况下必须暂停等待人工确认；
- 哪些操作绝对不能自动执行。

Skill 是 Markdown 文档（类似 HPC-Skills 格式），随 Run Ledger 包发布在 `skills/rl-skill.md`。MCP 客户端（如 Orca/Claude Code）在启动时加载此文档作为 system prompt 附加材料，或由用户手动放入 Agent context。

## 1. Skill 文档结构

```
skills/
  rl-skill.md          主 Skill 文档（面向 Agent）
  rl-skill-human.md    同一内容的面向人版本（附背景解释）
```

### 1.1 rl-skill.md 章节

| 章节 | 内容 |
|---|---|
| ## 0. What You Are | Skill 自我介绍：你在操作真实 HPC 集群，错误有实际代价 |
| ## 1. Tools Available | 工具列表（来自 07，简写 schema） |
| ## 2. Submit Workflow | 完整提交流程（必须遵守） |
| ## 3. Status Interpretation | lifecycle_state 解读表 |
| ## 4. When to Stop | 明确的停止条件（MUST NOT 清单） |
| ## 5. Recovery Protocol | NEEDS_RECONCILE / LOST 时的处理步骤 |
| ## 6. Artifact Validation | 什么时候调用 validate，什么时候算完成 |
| ## 7. Examples | 3 个端到端示例 |

### 1.2 Submit Workflow（规范化流程）

```
Step 1 → rl_preview_submit(spec)
         确认 existing=false 或 existing=true 且用户接受

Step 2 → 向用户展示以下内容：
         - job.sh 全文
         - 集群名称
         - 资源摘要（partition / ntasks / mem / time）
         - digest（十六进制，前 16 字符即可显示）
         - 是否复用已有 attempt（existing=true 时显示 attempt_id）

Step 3 → 等待用户明确口头确认（"yes"/"确认"/"ok"）
         若未确认，不得继续

Step 4 → rl_submit(spec, approval_digest=<来自 step 1 的 digest>)
         成功 → 记录 job_id + attempt_id
         SUBMISSION_UNKNOWN → 进入 Recovery Protocol

Step 5 → 轮询 rl_status 直到 lifecycle_state ∈ {SUCCEEDED, FAILED, FINISHED_UNVERIFIED, LOST}
         建议轮询间隔：前 5 分钟 60s 一次，之后 300s 一次

Step 6 → lifecycle_state=SUCCEEDED → rl_validate(attempt_id) → 检查 ArtifactValidationState
         → VALID → 任务完成，报告结果
         → INVALID → 报告详情，等待人工指示（不自动重试）
         → MISSING → 警告，等待人工指示

Step 7 → lifecycle_state=FAILED → 报告 exit_code + 日志尾部，不自动重试
         lifecycle_state=FINISHED_UNVERIFIED → 报告 exit_code（来自 receipt），等待人工确认
         lifecycle_state=LOST → Recovery Protocol
```

### 1.3 MUST NOT 清单

Agent 在没有用户当前对话中明确指示时**不得**：

| 禁止 | 原因 |
|---|---|
| 自动 rl_submit 而不经过 rl_preview_submit + 用户确认 | 防止意外提交 |
| 在 NEEDS_RECONCILE 状态下再次提交同一 intent | 可能变成重复计算 |
| 在 QUEUED / RUNNING 时 rl_cancel 而不经用户指示 | 可能中断已运行数小时的任务 |
| 自行调用 rl_resolve | 状态裁决必须由人判断 |
| 推断 FINISHED_UNVERIFIED = SUCCEEDED | 二者语义不同 |
| 在 ARTIFACT_INVALID 时自动修改参数并重新提交 | 参数变化改变科学问题，超出 Agent 权限 |

### 1.4 lifecycle_state 解读表

| lifecycle_state | Agent 应做 |
|---|---|
| QUEUED | 等待，继续轮询 |
| RUNNING | 等待，继续轮询 |
| SUCCEEDED | 调用 rl_validate；展示结果 |
| COMPLETED_UNVALIDATED | 提示用户已完成但尚未验收 |
| ARTIFACT_INVALID | 报告详情，等人工指示 |
| FAILED | 报告 exit_code + 日志，等人工指示 |
| FINISHED_UNVERIFIED | 明确告知"Slurm 状态不可见，exit receipt 记录 exit_code=X" |
| LOST | Recovery Protocol |
| NEEDS_RECONCILE | Recovery Protocol |
| NOT_SUBMITTED | 明确告知"提交被 Slurm 拒绝"（REJECTED）或"未执行"（NOT_SUBMITTED） |

### 1.5 Recovery Protocol

```
1. rl_reconcile(attempt_id)
   → ok, state updated → 重新 rl_status 解读
   → still NEEDS_RECONCILE → 告知用户，提供 attempt_id

2. 若 rl_reconcile 后仍 NEEDS_RECONCILE：
   告诉用户：
     "该提交结果仍不确定（attempt_id: <id>）。
      请在登录节点执行 `runledger doctor` 和
      `runledger status <attempt_id>` 确认状态，
      或执行 `runledger resolve <attempt_id> --as not-submitted --reason ...`"

3. Agent 不调用 rl_resolve，这是人工判断。
```

## 2. 发布方式

- `skills/rl-skill.md` 随 `runledger` Python 包在 `runledger/skills/` 下发布。
- 可通过 `python -m runledger.skills` 打印路径，方便集成到 MCP 客户端配置。
- 未来可在 ClawdHub 或类似平台发布独立版本。

## 3. 与 MCP Server 的关系

Skill 是**说明文档**，MCP Server 是**执行接口**。两者独立：

- Skill 在无 MCP 时仍然有效（Agent 可通过 CLI 执行同一流程）。
- 不在 Skill 文档里硬编码 MCP URL 或端口。
- Skill 更新节奏（配合工具变更）通过包版本号追踪。

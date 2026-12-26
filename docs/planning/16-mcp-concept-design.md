# 16 — MCP Concept Design

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

> Phase 3 | Status: **Draft for user review** | Requires decisions D-MCP-01 and D-MCP-02 before implementation begins.

---

## 1. 目标与范围

Run Ledger MCP Server 让 AI Agent（以及任何支持 MCP 的客户端）通过结构化工具调用访问作业生命周期能力。

**设计原则**（继承自 09-security-and-approval）：

- MCP 是调用接口，不是权威账本。账本由 429pro helper 独占写入。
- Preview digest 不等于授权。授权必须由独立的人机确认步骤产生。
- Phase 3 早期版本只发布只读 + 预览工具（L0 + L1），不开放写操作。
- 写操作（L2/L3）等 SQLite 单权威账本落地后进入 Phase 3 后期版本。

---

## 2. 决策请求（需用户批准）

### D-MCP-01：首版是否只发布只读 + 预览？

**背景**：当前 helper 使用 JSON 文件锁账本（过渡态）。多路径写入（CLI + MCP 同时写）在 JSON 锁下有竞争风险。SQLite `BEGIN IMMEDIATE` 迁移完成前，开放 MCP 写操作会引入新的并发隐患。

**选项 A（推荐）**：Phase 3 首版只发布 L0（只读）+ L1（预览，不写账本）工具。  
L2（reconcile/validate）和 L3（submit/cancel/resolve）等 SQLite 迁移后进入下个小版本。

**选项 B**：一次性发布全部工具，依赖现有 JSON 锁。  
风险：并发 CLI + MCP 场景下可能产生账本状态不一致。

---

### D-MCP-02：L3 写操作由哪个可信界面接收人的批准？

**背景**：rl_preview_submit 返回的 `approval_digest` 是对 canonical spec 的承诺，不是用户确认。用户确认必须通过独立渠道发生。

**选项 A（推荐）**：Agent Skill 强制工作流——Agent 展示 job.sh + digest 给用户，等待用户在对话中明确输入"confirm"/"确认"文字后，再调用 rl_submit(digest=...)。这是纯约定协议，不依赖额外基础设施。

**选项 B**：CLI 一次性令牌——用户在终端运行 `runledger approve-digest <digest>`，在 15 分钟内激活该 digest，MCP 侧检测激活状态后才允许 rl_submit。需要在 helper 增加 `activate_digest` action，双侧改动较大。

**选项 C**：MCP 侧内嵌确认——rl_submit 本身分两步（先返回确认提示，Agent 展示后以 `confirmed=true` 再次调用）。问题：Agent 可以在无用户参与的情况下自动传 `confirmed=true`，不满足独立授权要求。

---

## 3. 整体架构

```
Windows 本机
┌─────────────────────────────────────────────────────┐
│  AI Agent (Claude Code / 任意 MCP 客户端)            │
│       │  MCP stdio (JSON-RPC 2.0)                   │
│       ▼                                             │
│  runledger/mcp/server.py  (MCP Server)              │
│       │  import                                     │
│       ▼                                             │
│  runledger/backends/ssh.py  (SSHBackend)            │
│       │  SSH subprocess (BatchMode, encoding=utf-8) │
└───────┼─────────────────────────────────────────────┘
        │  stdin/stdout JSON-RPC
        ▼
429pro (10.144.144.1)
┌───────────────────────────────────────────────────┐
│  python3 -m runledger.helper                      │
│  权威账本：~/.runledger/helper_ledger.json         │
│  （目标：~/.runledger/ledger.db  SQLite WAL）      │
│       │                                           │
│       ▼                                           │
│  Slurm CLI (sbatch / squeue / scancel)            │
└───────────────────────────────────────────────────┘
```

**关键约束**：

- MCP Server 进程在 Windows 本机，通过 SSHBackend 调用 429pro helper。
- 账本只有 helper 写入，MCP Server 不直接读写账本文件。
- MCP Server 使用 `mcp` Python SDK（FastMCP 或原始 stdio transport）。
- 传输层：stdio（`mcp run runledger-mcp`），不用 HTTP/SSE（减少端口管理复杂度）。

---

## 4. 工具分层

| 层级 | 工具 | 副作用 | 是否需要 approval_digest | Phase 3 时序 |
|------|------|--------|--------------------------|--------------|
| L0 | rl_status, rl_list, rl_show_intent, rl_doctor | 无 | 否 | 早期 |
| L1 | rl_preview_submit, rl_preview_cancel | 无（不写账本） | 否（生成 digest，不消费） | 早期 |
| L2 | rl_reconcile, rl_validate | 写账本，不改 Slurm | 否（但记录 audit_log actor） | 晚期（SQLite 后） |
| L3 | rl_submit, rl_cancel, rl_resolve | 写账本 + 改 Slurm | **是** | 晚期（SQLite 后） |

---

## 5. 工具详细规格（L0 + L1，Phase 3 早期）

### 5.1 rl_status

**目的**：查询单个作业或 attempt 的当前状态。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "job_id": "string (optional)",
  "attempt_id": "string (optional)",
  "intent_key": "string (optional)"
}
```
至少提供 job_id / attempt_id / intent_key 之一。

**输出 schema**：
```json
{
  "success": true,
  "attempt_id": "uuid",
  "intent_key": "string",
  "job_id": "string | null",
  "lifecycle_state": "QUEUED|RUNNING|SUCCEEDED|FAILED|CANCELLED|NEEDS_RECONCILE|SUBMISSION_UNKNOWN|...",
  "slurm_state": "string | null",
  "artifact_state": "VALID|INVALID|UNCHECKED|null",
  "queued_at": "ISO 8601 UTC | null",
  "started_at": "ISO 8601 UTC | null",
  "ended_at": "ISO 8601 UTC | null",
  "evidence_source": "squeue|sacct|receipt|unknown",
  "observation_time": "ISO 8601 UTC",
  "warnings": ["string"]
}
```

**重要**：`evidence_source` 和 `observation_time` 必须返回，让 Agent 知道状态的可信度和时效性。429pro 无 sacct，`evidence_source` 通常为 `squeue` 或 `receipt`；作业消失时不能推断为 COMPLETED，应设 NEEDS_RECONCILE。

---

### 5.2 rl_list

**目的**：列出集群上的作业，支持过滤。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "lifecycle_state": ["string"] | null,
  "intent_key_prefix": "string | null",
  "limit": "integer (default 20, max 100)",
  "offset": "integer (default 0)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "total": "integer",
  "items": [
    {
      "attempt_id": "uuid",
      "intent_key": "string",
      "job_id": "string | null",
      "lifecycle_state": "string",
      "artifact_state": "string | null",
      "queued_at": "ISO 8601 UTC | null"
    }
  ]
}
```

---

### 5.3 rl_show_intent

**目的**：展示 intent 的完整定义（命令、工作目录、输入清单、历史 attempt）。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "intent_key": "string (required)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "intent_key": "string",
  "command": ["string"],
  "workdir": "string",
  "input_manifest": {"filename": "sha256", "...": "..."},
  "attempts": [
    {
      "attempt_id": "uuid",
      "attempt_number": "integer",
      "job_id": "string | null",
      "lifecycle_state": "string",
      "queued_at": "ISO 8601 UTC | null",
      "ended_at": "ISO 8601 UTC | null"
    }
  ]
}
```

---

### 5.4 rl_doctor

**目的**：诊断集群连通性、helper 版本、账本可访问性。

**输入 schema**：
```json
{
  "cluster": "string (required)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "ssh_ok": true,
  "helper_version": "integer",
  "ledger_path": "string",
  "ledger_accessible": true,
  "slurm_version": "string | null",
  "warnings": ["string"]
}
```

---

### 5.5 rl_preview_submit

**目的**：生成提交预览（job.sh 内容、资源规格、duplicate 检测），返回 approval_digest。不写账本，不调 sbatch。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "command": ["string (required)"],
  "workdir": "string (required)",
  "resources": {
    "partition": "string",
    "ntasks": "integer",
    "cpus_per_task": "integer",
    "mem": "string",
    "time": "string",
    "gres": "string | null",
    "nodelist": "string | null",
    "extra_sbatch": {"key": "value"}
  },
  "input_manifest": {"filename": "sha256"},
  "expected_artifacts": ["string"],
  "env": {"KEY": "VALUE"},
  "job_name": "string | null"
}
```

**输出 schema**：
```json
{
  "success": true,
  "intent_key": "string",
  "approval_digest": "string (sha256, server-side TTL 15min, one-time)",
  "job_sh": "string (完整的 job.sh 文本，Agent 必须展示给用户)",
  "existing_attempt": {
    "attempt_id": "uuid | null",
    "lifecycle_state": "string | null",
    "job_id": "string | null"
  },
  "idempotency_decision": "NEW_ATTEMPT|RETURN_EXISTING|BLOCKED_ACTIVE|BLOCKED_SUCCEEDED",
  "warnings": ["string"]
}
```

**关键**：`idempotency_decision` 告知 Agent 是否有活跃/已成功的 attempt。`BLOCKED_ACTIVE` 表示已有 QUEUED/RUNNING attempt，Agent 应告知用户，不应继续提交。`BLOCKED_SUCCEEDED` 表示已有 VALID artifact，Agent 应展示结果，不应重新提交。

**Agent 使用约束**（见 rl-skill.md）：
1. 必须将 `job_sh` 完整展示给用户。
2. 必须等待用户在对话中明确确认（不接受"好的"/"嗯"，要求明确的"确认"/"confirm"/"yes"/"是"）。
3. 收到确认后调用 rl_submit(approval_digest=...)。
4. 不得在 `idempotency_decision == BLOCKED_ACTIVE` 时继续提交。

---

### 5.6 rl_preview_cancel

**目的**：生成取消预览，返回 approval_digest。不执行 scancel。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "job_id": "string (required)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "job_id": "string",
  "attempt_id": "uuid | null",
  "current_state": "string",
  "approval_digest": "string (server-side TTL 15min, one-time)",
  "warnings": ["string"]
}
```

---

## 6. 工具详细规格（L2 + L3，Phase 3 晚期，SQLite 迁移后）

### 6.1 rl_reconcile（L2）

**目的**：通过 attempt_token 在 Slurm 中查找对应的 job_id，修复 SUBMISSION_UNKNOWN / NEEDS_RECONCILE 状态。写账本，不改 Slurm。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "attempt_id": "string (required)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "attempt_id": "uuid",
  "previous_state": "string",
  "new_state": "string",
  "job_id": "string | null",
  "matched_count": "integer",
  "message": "string"
}
```

**注意**：matched_count > 1 时，new_state 设为 NEEDS_RECONCILE（多匹配无法自动选择），需用户通过 CLI `runledger resolve` 手动处理。

---

### 6.2 rl_validate（L2）

**目的**：检查预期产物文件是否存在/有效，更新 attempt 的 artifact_state。写账本，不改 Slurm。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "attempt_id": "string (required)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "attempt_id": "uuid",
  "artifact_state": "VALID|INVALID|UNCHECKED",
  "artifacts": [
    {
      "path": "string",
      "exists": true,
      "size_bytes": "integer | null",
      "sha256": "string | null",
      "valid": true
    }
  ],
  "message": "string"
}
```

---

### 6.3 rl_submit（L3）

**目的**：执行真实提交。需要由 rl_preview_submit 生成的未使用、未过期的 approval_digest。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "approval_digest": "string (required)",
  "command": ["string (required)"],
  "workdir": "string (required)",
  "resources": { "...": "..." },
  "input_manifest": {"filename": "sha256"},
  "expected_artifacts": ["string"],
  "env": {"KEY": "VALUE"},
  "job_name": "string | null"
}
```

**服务端验证**（helper 执行）：
1. approval_digest 存在。
2. approval_digest 未使用（one-time）。
3. approval_digest 未过期（TTL 15min）。
4. canonical_spec 与 digest 中绑定的 spec 完全匹配。
5. 以上任意失败 → 返回 success=false，不调 sbatch，不写账本。

**输出 schema**：
```json
{
  "success": true,
  "attempt_id": "uuid",
  "job_id": "string | null",
  "lifecycle_state": "QUEUED|SUBMISSION_UNKNOWN|REJECTED",
  "attempt_token": "string",
  "message": "string"
}
```

---

### 6.4 rl_cancel（L3）

**目的**：执行 scancel。需要 approval_digest（由 rl_preview_cancel 生成）。

**输入 schema**：
```json
{
  "cluster": "string (required)",
  "job_id": "string (required)",
  "approval_digest": "string (required)"
}
```

**输出 schema**：
```json
{
  "success": true,
  "job_id": "string",
  "cancelled": true,
  "message": "string"
}
```

---

### 6.5 rl_resolve（L3，仅 CLI，不通过 MCP 暴露）

Agent Skill 明确禁止 Agent 调用 rl_resolve。此工具仅作为 CLI 命令提供，用于人工处理多匹配冲突。MCP 层不暴露 rl_resolve。

---

## 7. 传输层设计

### 7.1 传输方式

**选择：stdio（推荐）**

```bash
# 启动 MCP Server
runledger-mcp
# 或
python -m runledger.mcp.server
```

Agent 通过 stdio JSON-RPC 2.0 与 MCP Server 通信。

**理由**：
- 无需管理监听端口和证书。
- 进程生命周期与 Agent 会话绑定，会话结束自动清理。
- 429pro SSH 连接由 SSHBackend 在 MCP Server 进程内管理，不暴露到外部。
- 符合 MCP SDK 默认用法。

**放弃 HTTP/SSE 的理由**：增加端口管理、防火墙规则和 TLS 配置复杂度，对本项目没有收益。

---

### 7.2 MCP Server 实现结构

```
runledger/
  mcp/
    __init__.py
    server.py          # FastMCP 应用入口，工具注册
    tools/
      __init__.py
      read_tools.py    # L0: rl_status, rl_list, rl_show_intent, rl_doctor
      preview_tools.py # L1: rl_preview_submit, rl_preview_cancel
      write_tools.py   # L2+L3: rl_reconcile, rl_validate, rl_submit, rl_cancel
    digest_store.py    # 内存 digest 状态管理（TTL + one-time use）
    service.py         # 业务逻辑层，调用 SSHBackend
```

**pyproject.toml 新增**：
```toml
[project.optional-dependencies]
mcp = ["mcp>=1.0.0"]

[project.scripts]
runledger-mcp = "runledger.mcp.server:main"
```

---

### 7.3 服务层（service.py）

MCP 工具函数只做参数验证和格式转换，业务逻辑集中在 `service.py`，可被测试独立调用。

```python
class RunLedgerService:
    def __init__(self, backend: SSHBackend):
        self.backend = backend

    async def get_status(self, job_id=None, attempt_id=None) -> dict: ...
    async def list_jobs(self, filters: dict) -> dict: ...
    async def preview_submit(self, spec: dict) -> dict: ...
    async def preview_cancel(self, job_id: str) -> dict: ...
    # Phase 3 晚期:
    async def reconcile(self, attempt_id: str) -> dict: ...
    async def validate(self, attempt_id: str) -> dict: ...
    async def submit(self, spec: dict, approval_digest: str) -> dict: ...
    async def cancel(self, job_id: str, approval_digest: str) -> dict: ...
```

---

## 8. Digest 协议详细规格

### 8.1 Digest 生成（rl_preview_submit）

```
canonical_spec = json.dumps({
    "action": "submit",
    "cluster": cluster,
    "command": sorted_or_deterministic_command_list,
    "workdir": workdir,
    "resources": canonicalized_resources,
    "input_manifest": sorted_input_manifest,
    "expected_artifacts": sorted_expected_artifacts,
    "env": sorted_env,
    "job_name": job_name
}, sort_keys=True, separators=(',', ':'), ensure_ascii=True)

approval_digest = sha256(canonical_spec.encode('utf-8')).hexdigest()
```

### 8.2 Digest 存储（server 进程内）

```python
# digest_store.py
_store: dict[str, DigestEntry] = {}

@dataclass
class DigestEntry:
    digest: str
    canonical_spec: str
    created_at: float      # time.monotonic()
    ttl_seconds: int = 900  # 15 分钟
    used: bool = False

def register(digest: str, spec: str) -> None: ...
def consume(digest: str, spec_to_verify: str) -> bool:
    """返回 True 当且仅当 digest 存在、未过期、未使用，且 spec 完全匹配。消费后标记 used=True。"""
    ...
def cleanup_expired() -> None: ...
```

**重要限制**：
- Digest 存储在 MCP Server 进程内存中，进程重启后失效（需重新 preview）。
- 进程内存存储对此场景足够：TTL 15 分钟，同一会话内使用。
- 不需要持久化：Digest 是临时授权令牌，不是账本数据。

### 8.3 Digest 验证（rl_submit）

helper 侧（将来）或 MCP Server 侧（当前过渡态）执行验证：

```python
def verify_and_consume(digest: str, submitted_spec: dict) -> VerifyResult:
    canonical = canonicalize(submitted_spec)
    expected_digest = sha256(canonical).hexdigest()
    if expected_digest != digest:
        return VerifyResult(ok=False, reason="spec_mismatch")
    return digest_store.consume(digest, canonical)
```

---

## 9. Config 文件集成

MCP Server 启动时读取 `~/.runledger/config.toml`（与 CLI 同一配置文件），通过 `--cluster` 参数指定默认集群：

```bash
runledger-mcp --cluster 429pro
# 或环境变量
RUNLEDGER_CLUSTER=429pro runledger-mcp
```

工具调用中的 `cluster` 参数可覆盖默认值。

---

## 10. 权限控制（write-whitelist）

```bash
# 只读模式（默认）
runledger-mcp

# 允许 L2（reconcile + validate）
runledger-mcp --allow-write rl_reconcile,rl_validate

# 允许全部写操作
runledger-mcp --allow-write rl_reconcile,rl_validate,rl_submit,rl_cancel
```

调用未授权的写工具时，MCP Server 返回 `{"success": false, "error": "tool_not_permitted", "message": "..."}`，不调用 SSHBackend。

---

## 11. 错误规范

所有工具失败时返回统一格式：

```json
{
  "success": false,
  "error": "error_code",
  "message": "human readable explanation",
  "details": {}
}
```

| error_code | 含义 |
|---|---|
| `ssh_connection_failed` | SSH 连接 429pro 失败 |
| `helper_error` | Helper 返回错误 |
| `job_not_found` | job_id / attempt_id 不在账本中 |
| `digest_invalid` | approval_digest 无效、过期或已使用 |
| `spec_mismatch` | 提交 spec 与 digest 绑定的 spec 不匹配 |
| `tool_not_permitted` | 工具未在 --allow-write 白名单中 |
| `active_attempt_exists` | 已有 QUEUED/RUNNING attempt，不应重新提交 |
| `succeeded_attempt_exists` | 已有 VALID 结果，不应重新提交 |
| `needs_human_resolution` | 账本状态需要人工 CLI 处理（NEEDS_RECONCILE 多匹配）|

---

## 12. Audit Log

每次工具调用写入 audit_log（账本 SQLite 表，Phase 3 晚期）：

```
id, ts, actor ("mcp:<session_id>"), action, attempt_id, job_id, approval_digest, outcome
```

L0/L1（只读/预览）：outcome = "preview" 或 "read"。  
L2：outcome = "ledger_updated" 或 "no_change"。  
L3：outcome = "submitted"/"cancelled"/"rejected"/"digest_failed"。

---

## 13. 测试矩阵新增（Phase 3）

在现有 106 passed + 34 skipped + 1 xfailed 基础上新增：

| ID | 类型 | 场景 | 验收标准 |
|----|------|------|----------|
| M01 | unit | rl_status 返回 evidence_source + observation_time | 字段存在且非空 |
| M02 | unit | 作业消失时 rl_status 不推断 COMPLETED | lifecycle_state = NEEDS_RECONCILE |
| M03 | unit | rl_preview_submit 返回正确 idempotency_decision | BLOCKED_ACTIVE 时 existing_attempt 包含 job_id |
| M04 | unit | Digest TTL 15min 后过期，rl_submit 拒绝 | success=false, error=digest_invalid |
| M05 | unit | Digest one-time use：消费一次后第二次调用失败 | 第二次 success=false |
| M06 | unit | spec_mismatch：提交 spec 与 digest 绑定不匹配时拒绝 | success=false, error=spec_mismatch |
| M07 | unit | tool_not_permitted：只读模式调用 rl_submit 返回错误 | success=false, error=tool_not_permitted |
| M08 | integration | 完整 L0+L1 工作流（fake backend）| rl_doctor → rl_preview_submit → rl_status |
| M09 | integration | L3 工作流（fake backend）| preview → consume digest → submit → status → validate |
| M10 | integration | L3 digest 验证失败不调 sbatch | sbatch_calls == 0 |
| M11 | black-box | expected_artifacts 变更触发 rl_validate 失败再成功 | 文件缺失 → INVALID；补齐 → VALID；全程 sbatch_calls==1 |
| M12 | black-box | rl_reconcile 在 SUBMISSION_UNKNOWN 下找回 job_id | new_state != SUBMISSION_UNKNOWN |

---

## 14. Agent Skill 文件更新（runledger/skills/rl-skill.md）

现有 rl-skill.md 需新增以下约束段：

```markdown
## MCP 工具使用约束

### 提交（L1 → L3）

1. 调用 rl_preview_submit，获得 job_sh、approval_digest 和 idempotency_decision。
2. 若 idempotency_decision == BLOCKED_ACTIVE：告知用户已有活跃作业，不继续。
3. 若 idempotency_decision == BLOCKED_SUCCEEDED：展示已有结果，不继续。
4. 展示完整 job_sh 给用户（不可省略或摘要）。
5. 等待用户在当前对话明确输入确认词（"确认"/"confirm"/"yes"/"是"）。
   - "好的"/"嗯"/"OK" 不算确认。
   - 用户语气模糊时，重新确认一次。
6. 确认后调用 rl_submit(approval_digest=...)。
7. 轮询 rl_status，观察至 SUCCEEDED / FAILED（间隔 ≥ 10s，超时 120s 后告知用户继续等待）。
8. 状态达到 SUCCEEDED 后调用 rl_validate。

### 禁止行为

- 不得在 rl_preview_submit 返回后自动调用 rl_submit，无论 idempotency_decision 为何值。
- 不得调用 rl_resolve（该工具不通过 MCP 暴露）。
- 不得将 NEEDS_RECONCILE 推断为 FAILED 并自动重提。
- 不得将 FINISHED_UNVERIFIED 推断为 SUCCEEDED。
- 不得在未获用户明确指令时 cancel QUEUED/RUNNING 作业。
- 状态为 ARTIFACT_INVALID 时，向用户报告，不自动重提。

### NEEDS_RECONCILE 恢复

1. 调用 rl_reconcile(attempt_id=...)。
2. 若返回 matched_count > 1（new_state = NEEDS_RECONCILE）：
   告知用户："存在多个匹配作业，需要手动处理，请运行 `runledger doctor` 或 `runledger status` 并联系管理员。"
   不要继续自动处理。
3. 若成功找回 job_id：继续轮询 rl_status。
```

---

## 15. 版本规划

| 版本 | 内容 |
|------|------|
| v0.3.0 | L0 + L1 工具（只读 + 预览），stdio transport，测试 M01–M08 |
| v0.4.0 | SQLite 迁移完成，L2 工具（reconcile + validate），测试 M09–M12 |
| v0.5.0 | L3 工具（submit + cancel），完整 audit_log，Agent Skill 更新，完整 write-whitelist |

---

## 16. 未解决的开放问题（继承到 13-open-decisions）

| ID | 问题 | 状态 |
|----|------|------|
| D-MCP-01 | Phase 3 首版是否只发布 L0+L1？ | **需用户批准** |
| D-MCP-02 | L3 写操作由哪个可信界面接收人的批准？ | **需用户批准** |
| D-MCP-03 | Digest 是否需要持久化到 helper 侧（进程重启后仍有效）？ | 暂定进程内存，待评估 |
| D-MCP-04 | MCP Server 是否需要多集群同时连接（对应多个 SSHBackend）？ | 暂定单集群，待评估 |
| D-MCP-05 | rl_validate 是否需要支持自定义 checker 插件（QE/VASP artifact）？ | Phase 4 议题 |

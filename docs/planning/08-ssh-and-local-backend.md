# 08 SSH 传输与 Helper 协议设计

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 目标

- **客户端（Windows/Python）**负责：构造 JSON 请求、SSH 调用、解析 JSON 响应；不写 Ledger，不运行 sbatch。
- **Helper（429pro/Python 3.x）**负责：写 SQLite Ledger、运行 sbatch/squeue/scancel、执行 artifact 验收；是 Ledger 的唯一写者。
- 单一写者 → 无多写者竞争；并发安全由 SQLite `BEGIN IMMEDIATE` 保证；`fcntl` 不再需要。

## 1. 传输层：SSHTransport

```
Client (Windows)          SSH stdin→stdout            Helper (429pro)
  |                                                         |
  |── json request ──────────────────────────────────────► |
  |                                                         | (action)
  |◄─────────────────────────────────────── json response ─|
```

### 1.1 实现方式

- 使用系统 `ssh.exe`（Windows 自带 OpenSSH ≥8.1，不引入 Paramiko）。
- 命令模板：
  ```
  ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=30 <ssh_config_alias>
      python3 <helper_path> --mode=rpc
  ```
- stdin/stdout 传 newline-delimited JSON（NDJSON）：每个请求/响应占一行，`\n` 结束。
- 单次 RPC 一问一答，完成后关闭连接（无长连接、无多路复用需求）。
- ssh 退出码 255 → `TransportError("SSH connection failed")`；其他非零 → helper 层错误（JSON 体含 error 字段）。

### 1.2 超时处理

| 阶段 | 超时值（可配置） | 行为 |
|---|---|---|
| SSH 连接 | ConnectTimeout=10s | TransportError，不写 Ledger |
| sbatch 执行 | 120s（subprocess timeout） | SUBMISSION_UNKNOWN，保留 attempt |
| 普通 RPC（query/cancel） | 30s | TransportError |
| artifact 验收 | 300s（checker 可覆盖） | TransportError，状态不变 |

### 1.3 LocalTransport（开发 / 429pro 本地运行）

相同接口，直接 `subprocess.run(["python3", helper_path, "--mode=rpc"], ...)` 调用，无 SSH。用于：
- 在登录节点直接运行。
- fake-slurm 单元测试（helper_path = `tests/fake_helper.py`）。

### 1.4 SSH 配置要求

- 客户端 `~/.ssh/config` 须有 Host 别名 `hpc429`（`clusters.toml` 中 `ssh_host = "hpc429"`）。
- Run Ledger 不保存用户名、密钥路径；这由用户的 SSH config 维护。
- 多 Agent 并发从同一 Windows 机器发起 → 每个 MCP/CLI 调用独立 SSH 连接，helper 通过 SQLite `BEGIN IMMEDIATE` 串行。

## 2. Helper 协议

### 2.1 请求结构

```json
{
  "runledger_version": "0.1.0",
  "action": "submit_intent",
  "args": { ... }
}
```

### 2.2 响应结构

```json
{
  "ok": true,
  "result": { ... }
}
```

错误：
```json
{
  "ok": false,
  "error": { "code": "SUBMISSION_UNKNOWN", "message": "sbatch timeout after 120s" }
}
```

### 2.3 版本协商

- 请求携带 `runledger_version`；helper 检查 major 版本相同才执行，否则返回 `VERSION_MISMATCH`。
- Helper 响应附带 `helper_version`；客户端记录在 attempt 的 `execution_fingerprint`。

### 2.4 支持的 Action

| action | 写 Ledger | 调 Slurm |
|---|---|---|
| `ping` | 否 | 否 |
| `submit_intent` | 是 | sbatch |
| `query_job_state` | 是（更新 slurm_state） | squeue |
| `reconcile_entry` | 是 | squeue |
| `cancel_job` | 是 | scancel |
| `validate_artifacts` | 是 | 否 |
| `list_intents` | 否 | 否 |
| `get_attempts` | 否 | 否 |
| `resolve` | 是 | 否 |

## 3. Job Script 生成

**不使用 `--wrap`**，避免 shell 转义和 quote injection。每次 submit 生成文件：

```
<workdir>/.runledger/<attempt_id>/job.sh
```

模板：
```bash
#!/usr/bin/env bash
#SBATCH --job-name=...
#SBATCH --partition=...
#SBATCH --ntasks=...
#SBATCH --mem=...
#SBATCH --output=...
#SBATCH --error=...
#SBATCH --comment=rl:<attempt_token>
# [其他 ResourceSpec 字段]

source /usr/share/modules/init/bash
# env_setup 列表逐行展开（来自 ClusterProfile）
# conda activate xxx（如有）

# 进入工作目录
cd -- "${WORKDIR:-<workdir>}"

# 写 started receipt
cat > ".runledger/<attempt_id>/receipt.started.json" <<'RECEIPT'
{"event_type":"started","attempt_id":"<attempt_id>","pid":$$,"slurm_job_id":"${SLURM_JOB_ID}"}
RECEIPT

# 执行命令
<command>
EXIT_CODE=$?

# 写 exited receipt
printf '{"event_type":"exited","exit_code":%d,"slurm_job_id":"%s"}\n' $EXIT_CODE "$SLURM_JOB_ID" \
  > ".runledger/<attempt_id>/receipt.exited.json"

exit $EXIT_CODE
```

说明：
- command 由 `shlex.join(argv_list)` 或 command string 直接展开，不经 `--wrap`。
- receipt 文件路径相对 workdir，helper 通过 SSH 读取（后续 query 阶段）。
- `#SBATCH --comment=rl:<attempt_token>` 用于 reconcile（见 04）；429pro 是否保留 `--comment` 至查询时刻尚待 canary 验证（UNKNOWN，见 13）。

## 4. Receipt 机制

| 文件 | 时机 | 内容 |
|---|---|---|
| `receipt.started.json` | 作业脚本首行执行后写入 | event_type, attempt_id, pid, SLURM_JOB_ID |
| `receipt.exited.json` | 命令结束后写入 | event_type, exit_code, SLURM_JOB_ID |

Receipt 只作补充证据，不覆盖 squeue 查询结果。解读规则：
- squeue 能查到 → 以 squeue 为准；
- squeue 查不到 + exited receipt → lifecycle=FINISHED_UNVERIFIED（记录 exit_code，不推断 COMPLETED）；
- squeue 查不到 + 无 receipt → lifecycle=LOST。

## 5. Slurm 命令约束（429pro 实测）

- `sbatch --parsable <job.sh>` → stdout 只含 job_id（整数字符串），解析失败 → SUBMISSION_UNKNOWN。
- `squeue --noheader --format='%i|%T|%k' --user=$USER` → 只查询当前用户，不加 `-j <job_id>`（避免空队列返回错误）。
- `scancel <job_id>` → 无确认输出，退出码=0 或 1。
- `sacct` **不可用**（AccountingStorageType=(null)）。
- `scontrol show job <id>` → 可用，但 MinJobAge=300s 后不可见；不作主查询路径（格式解析脆弱）。

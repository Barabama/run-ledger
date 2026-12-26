# 04 架构设计（方案 B）

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 核心决策

**选择方案 B**：Windows 本地 ≠ 权威；429pro 上安装受控 helper，持有权威 Ledger 与 Slurm 交互；Windows 通过 SSH 调用 helper 的子命令（JSON 输入/输出）。

理由：

1. **429 现实约束**：无 sacct（accounting disabled），MinJobAge=300s，作业结束 ~5 分钟后从 squeue 消失 → 客户端"查不到作业"≠"未提交"≠"已完成"。权威记录必须由**能持久化证据且离 Slurm 最近**的进程管理。
2. **并发与锁**：Windows `fcntl` 不存在；/nfs_hdd 在 429pro 上是本机 ext4（429e 是否 NFS 挂载 UNKNOWN，但 SQLite WAL 在 NFS 上不可靠），多 Windows 客户端不能共享本地文件锁 → 权威 Ledger 只能在 429pro。
3. **SSH 中断恢复**：Windows → SSH → sbatch 过程中，网络断开、超时、sbatch 返回未读取到，只有 429pro 上的 helper 能事务性地"预占 attempt → 提交 → 确认或标记 UNKNOWN"。
4. **后续扩展**：作业端回执由 helper 在 429pro 本地归档（B5070/B5071 类似方案）。

代价：helper 需部署/升级；helper 与 Windows 客户端版本漂移风险；用户必须 SSH 访问 429pro；helper 故障影响所有用户 → 通过版本检测 + 本地模式降级。

## 1. 架构分层

```
┌────────────── Windows 本地 (10.144.144.57) ──────────────┐
│  Run Ledger Client (runledger CLI / Python API / MCP)   │
│    ↓ 调用系统 OpenSSH（ssh.exe），不引入 Paramiko           │
└────────────────────────────────────────────────────────────┘
              ↓ SSH (mcmf429@10.144.144.1)
┌────────────── 429pro (Slurm 控制节点) ────────────────────┐
│  Run Ledger Helper (runledger-helper)                   │
│    - 权威 Ledger (SQLite, /nfs_hdd/2025/gaominliang/.runledger/) │
│    - Slurm CLI 适配器 (sbatch/squeue/scontrol/scancel)   │
│    - 子命令接口 (JSON stdin → JSON stdout)                │
│    ↓ sbatch/squeue/...                                    │
│  Slurm 23.11.4 (ClusterName=cluster)                    │
└────────────────────────────────────────────────────────────┘
              ↓ 分发到分区
┌────────────── 计算节点 (429pro / 429e) ───────────────────┐
│  作业脚本（由 sbatch 启动）                                 │
│    - module load / conda activate                        │
│    - 调用 runledger-helper receipt started (若安装)        │
│    - 执行用户命令 (vasp / pw.x / ...)                       │
│    - 调用 runledger-helper receipt exited $? (若安装)      │
└────────────────────────────────────────────────────────────┘
```

## 2. 组件详述

### 2.1 Windows 客户端（runledger）

**角色**：用户/Agent 的接口，不持有权威状态。

**功能**：

- Python API：`RunLedgerClient(cluster="429pro")`，调用 `submit_intent(...)` → SSH helper → 返回 `SubmissionResult`。
- CLI：`runledger --cluster 429pro submit --intent-file intent.json`，JSON 输出。
- MCP Server：`runledger-mcp`，工具 `inspect_cluster`/`preview_job`/`submit_job`/`job_status`/`list_jobs`/`reconcile_job`/`collect_artifacts`/`cancel_job` 等（见 09）。
- 兼容层：`htvasp.slurm.SlurmJobManager()` → 内部调 `RunLedgerClient`，保持旧接口。

**无**：本地不写 Ledger 副本（0.1）；本地可缓存只读快照（0.3 可选）。

### 2.2 429pro Helper（runledger-helper）

**角色**：权威 Ledger 管理者 + Slurm 交互代理。

**部署**：

- 路径：`/nfs_ssd/softwares/runledger/bin/runledger-helper`（或用户 `~/.local/bin`，待定）
- 语言：Python 3（429pro 系统 Python 版本 UNKNOWN，需只读核实 `python3 --version`；目标 ≥3.9；`tomllib` 需 3.11，helper 端不读 TOML）
- 依赖：仅 stdlib（sqlite3, subprocess, json, hashlib, argparse）；并发由 SQLite 事务（`BEGIN IMMEDIATE`）保证
- Ledger 位置：`/nfs_hdd/2025/gaominliang/.runledger/cluster_<name>/ledger.db`（每用户、每集群一个 SQLite）

**子命令接口**（JSON RPC-like，stdin → stdout）：

```bash
runledger-helper --cluster 429pro submit_intent < intent_payload.json
runledger-helper --cluster 429pro query_job_state '{"job_id": "12345"}'
runledger-helper --cluster 429pro reconcile_entry '{"intent_key": "..."}'
runledger-helper --cluster 429pro list_intents '{"state": ["active"]}'
runledger-helper --cluster 429pro cancel_job '{"job_id": "12345"}'
runledger-helper --cluster 429pro receipt started|exited '{"attempt_id": "...", "exit_code": 0}'
```

每个子命令：

- 输入：JSON（stdin 或命令行字符串参数）
- 输出：JSON（stdout）：`{"ok": true, "result": {...}}`  或  `{"ok": false, "error": "..."}`
- 错误：非零退出码 + stderr

**事务流程（submit_intent）**：

1. 解析输入（command, resources, workdir, ...）；
2. 计算 intent_key（canonical fingerprint）；
3. `BEGIN TRANSACTION`；
4. 查 ledger：已有 pending/running → 返回已有；已 completed+artifact_valid → 返回成功；failed/timeout → 检查 retry policy；
5. 预占 attempt：INSERT attempt 表（state=SUBMISSION_PENDING, attempt_token=uuid）；
6. COMMIT；
7. 在 `workdir/.runledger/<attempt_id>/job.sh` 写出生成的作业脚本（module init、env_setup、receipt、用户命令），构造 sbatch 参数（含 `--comment=rl:{attempt_token}`）；不使用 `--wrap`，避免 shell 引号注入；
8. 调用 sbatch，捕获 stdout/stderr，解析 `Submitted batch job 12345`；
9. 若成功：UPDATE attempt SET state=SUBMITTED, job_id=12345；
10. 若失败：
    - CalledProcessError（非零退出）→ **rejected**：UPDATE state=REJECTED, error_message=stderr；
    - OSError / timeout / sbatch 未返回 job_id → **unknown**：UPDATE state=SUBMISSION_UNKNOWN, error_message=...；
11. 返回 JSON。

**Ledger 表结构**（见 05）。

### 2.3 Slurm CLI 适配器（helper 内部）

封装 `subprocess.run(['sbatch', ...], capture_output=True, text=True, timeout=120)`。

**关键选项**：

- `--parsable`：输出仅作业 ID，便于解析。
- `--chdir=<workdir>`：工作目录。
- `--comment=rl:<attempt_token>`：唯一 token（若 `%k` 可查询，可按此恢复；见 canary 决策 13）。
- `--export=ALL,RUNLEDGER_ATTEMPT_TOKEN=<token>`：env 传给作业。
- 作业脚本文件：用户命令写入生成的 `job.sh`（`shlex.join` 处理 argv 形式），不用 `--wrap`。
- 其他：`--job-name`/`--output`/`--error`/`--mem`/`--nodes`/`--ntasks`/`--cpus-per-task`/`--gres`/`--partition`/`--time`/`--nodelist`/`--dependency`/`--account`/`--qos`/`--array`（0.3）

**状态查询**（query_job_state）：

```bash
squeue --job <job_id> --format='%T' --noheader  # 存活作业
# 若空，尝试 scontrol show job <job_id>（约 MinJobAge 窗口）
# 429 无 sacct
```
返回 Slurm 状态（PENDING/RUNNING/COMPLETED/FAILED/TIMEOUT/...）或 NOT_FOUND（查不到 ≠ 未提交）。

**Reconciliation**（reconcile_entry）：

若 attempt 表某条 state=SUBMISSION_UNKNOWN：

1. 按 `--comment=rl:<token>` 查 squeue：`squeue --format='%i|%T|%k' --noheader | grep "rl:<token>"`；
2. 若恰好 1 条匹配 → 采纳 job_id，UPDATE state=SUBMITTED；
3. 若 0 条 → 保持 UNKNOWN（可能已结束 >MinJobAge，可能真未提交）；
4. 若 >1 条 → ERROR（Slurm bug 或 token 冲突，需人工）。

**作业端回执**：作业脚本在启动时调 `runledger-helper receipt started --attempt-token $RUNLEDGER_ATTEMPT_TOKEN`；退出时 `trap 'runledger-helper receipt exited $?' EXIT`。Helper 写 receipt 表（attempt_id, event_type, timestamp, payload）→ 补充证据，但不覆盖 Ledger 主状态（Slurm squeue 仍权威）。

### 2.4 Transport 抽象

`Transport` 基类（`core/transport.py`）：

```python
class Transport(ABC):
    @abstractmethod
    def execute_helper_command(self, cluster: str, subcommand: str, payload: dict) -> dict:
        """返回 {"ok": bool, "result"|"error": ...}"""
```

实现：

- `LocalTransport`：直接 `subprocess.run(['runledger-helper', ...], input=json.dumps(payload))`（MVP，仅 429pro 本地）。
- `SSHTransport`（0.2）：`subprocess.run(['ssh', '-o', 'BatchMode=yes', '<ssh_config_alias>', 'runledger-helper', ...], input=...)`；不引入 Paramiko/asyncssh。

Client 通过 `ClusterProfile.transport` 选择。

## 3. 数据流（submit_intent 示例）

```
Windows: runledger submit --cluster 429pro --intent-file i.json
  ↓ Python: RunLedgerClient.submit_intent(intent)
  ↓ SSHTransport.execute_helper_command("429pro", "submit_intent", payload)
  ↓ subprocess.run(['ssh', 'mcmf429@10.144.144.1', 'runledger-helper', '--cluster', '429pro', 'submit_intent'], input=json)
429pro: runledger-helper 进程启动
  ↓ 读 stdin JSON
  ↓ SQLite: SELECT … WHERE intent_key=…
  ↓ SQLite: INSERT attempt (state=SUBMISSION_PENDING)
  ↓ subprocess: sbatch --parsable --comment=rl:xxx --wrap='...'
  ↓ 解析 job_id=12345
  ↓ SQLite: UPDATE attempt SET state=SUBMITTED, job_id=12345
  ↓ 写 stdout JSON: {"ok": true, "result": {"job_id": "12345", ...}}
  ↓ 退出
SSH 返回 stdout
Windows: 解析 JSON，返回 SubmissionResult(job_id="12345", state=SUBMITTED, existing=False)
```

## 4. 失败模式与恢复

| 失败点 | 结果 | 恢复 |
|---|---|---|
| Windows → SSH 断开（helper 未启动） | Client 异常：SSHError | 用户重试（幂等 → 查到 pending/running 返回已有） |
| helper INSERT attempt 后、sbatch 前崩溃 | attempt 表留 SUBMISSION_PENDING | reconcile_entry 按 comment token 查；0 匹配时**不能**断定未提交（作业可能已结束并超过 MinJobAge），检查 receipt 与输出目录；仍无证据 → SUBMISSION_UNKNOWN，由人工 `resolve --as not-submitted` 确认 |
| sbatch 被 Slurm 拒绝（配额/配置错误） | helper 捕获非零退出 → REJECTED | 用户修正配置重试（新 attempt） |
| sbatch 超时 / OSError | helper → SUBMISSION_UNKNOWN | reconcile_entry |
| sbatch 返回 job_id，helper UPDATE 前崩溃 | attempt 留 SUBMISSION_PENDING，作业实际运行 | reconcile_entry 找到 → 修复 |
| 作业 TIMEOUT/NODE_FAIL | Slurm 状态 → ledger 周期轮询更新 | retry policy 决定是否自动重试（新 attempt） |
| 作业 COMPLETED，artifact 缺失 | artifact_state=INVALID | 人工或 Agent 决定重跑 |
| MinJobAge 过期，squeue 查不到 | slurm_state=NOT_FOUND | 有 exited receipt → 记录 `exit_code`，attempt_state=FINISHED_UNVERIFIED（不推断 Slurm COMPLETED）；无 receipt → LOST，交 artifact 验收或人工判定 |

## 5. 与现有架构差异

| 对比项 | ht-vasp(B) | Run Ledger 方案 B |
|---|---|---|
| 权威 Ledger | 客户端文件（NFS？本地？） | 429pro SQLite |
| 提交三态 | 二态（成功/失败，未知→失败） | 三态（accepted/rejected/**unknown**） |
| 并发锁 | fcntl（POSIX-only） | SQLite 事务（跨平台） |
| Reconciliation | 客户端调 sacct/squeue | helper 调 squeue（无 sacct） |
| 作业端证据 | 无 | receipt (started/exited) |
| SSH 断开 | 客户端 try/except → reconcile_required | helper 事务 + reconcile |
| Windows 支持 | 有限（无 fcntl） | ✔（SSH 调 helper） |

## 6. 安全与权限

- helper 不暴露任意 shell（子命令 allowlist）。
- MCP 写操作（submit/cancel）需 approval（见 09）。
- SSH 密钥/密码不由 Run Ledger 管理（用户自己配 `~/.ssh/config`）。
- Ledger 文件权限：0600（仅当前用户）。
- 作业脚本不含用户密码/token（通过 env/module 传配置路径，不直接传值）。

## 7. 路线图

- Phase 0.1：本地模式（Windows 本地 fake Slurm + helper 在本地测试）→ 核心数据模型 + SQLite + 幂等 + reconcile + artifact 接口。
- Phase 0.2：SSH 模式 + 429pro 部署 helper + 真实 Slurm 测试（需批准 canary）。
- Phase 0.3：MCP + Skill + 作业端回执 + array/dependency。

## 8. 待批准项（进 13-open-decisions）

- D1：helper 部署路径（系统 /opt/runledger？软件目录？用户 ~/.local？）
- D2：Ledger 位置（`~/.runledger/` vs `/nfs_hdd/.../`）
- D3：canary 提交（验证 `--comment` 可查询性、MinJobAge 实测、GPU 分配）
- D4：helper 版本检测与降级策略（客户端与 helper 版本不匹配时行为）
- D5：429e 对 /nfs_hdd 访问方式（NFS？本机？→ 决定 429e 能否运行 helper）

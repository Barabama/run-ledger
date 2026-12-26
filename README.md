# RunLedger（run-ledger）

[![version](https://img.shields.io/badge/version-0.1.0-blue)](#版本与发布状态)
[![python](https://img.shields.io/badge/python-%3E%3D3.11-blue)](#安装)
[![core dependencies](https://img.shields.io/badge/core%20dependencies-0-brightgreen)](#安装)

**RunLedger 是 Slurm 作业生命周期账本，不是工作流引擎。** 它核心只回答四个问题：**作业是否提交、是否完成、产物是否通过验收、现在能否重试。**

`0.1.0` 是整合整改版本（开发分支 `refactor/consolidation`，合并回 `main` 后打 `v0.1.0` tag）。本版将 Python SDK、CLI 与 MCP 统一到同一个服务入口 `runledger.service.RunService`，默认 SSH 直连免远端预装包，审批凭据持久化到本机 SQLite，并修复了一批“案例暴露但根因在通用模块”的缺陷。架构细节见 [docs/architecture.md](docs/architecture.md)，执行与交接记录见 [docs/development/v0.1.0-consolidation.md](docs/development/v0.1.0-consolidation.md)。

## 版本与发布状态

- 包名：`run-ledger`；导入名：`runledger`；版本统一为 **`0.1.0`**（包内 `runledger.__version__` 为单一权威来源，与 `pyproject.toml` 保持一致；`--version`、`doctor` 与 MCP `SERVER_VERSION` 均读取它，确保反映进程实际加载的代码版本，不受环境内旧安装元数据残留干扰）。
- Python：**>= 3.11**（使用标准库 `tomllib`、`sqlite3` 等）。核心**零第三方依赖**；MCP 为可选 extra：`mcp>=2.3,<3`。
- 本次 v0.1.0 整改**不发布 PyPI**，也**不自动执行真实集群 Canary 验证**。安装请直接从源码仓库或本地目录安装。

## 安装

```bash
# 核心（纯标准库，零第三方依赖）
pip install .

# 带 MCP server 支持
pip install ".[mcp]"

# 开发环境（pytest + MCP）
pip install -e ".[dev,mcp]"
```

安装后提供三个命令行入口：

| 入口 | 对应模块 | 说明 |
|---|---|---|
| `runledger` | `runledger.cli:main` | 统一 CLI（全部子命令委托给 `RunService`） |
| `runledger-mcp` | `runledger.mcp.server:main` | MCP stdio server（也可运行 `python -m runledger.mcp`） |
| `runledger-helper` | `runledger.helper:main` | `helper` 模式在远端使用的 JSON-RPC helper |

`mode = "ssh"`（默认）**不需要在远端安装 `run-ledger` 包**，远端只需有 `python3`（标准库即可）、`sbatch` / `squeue` / `scancel`，以及用户家目录和作业目录的写权限。

## 三种工作模式对比

集群 `mode` 在配置文件中按集群设置。`VALID_MODES` 为 `("ssh", "helper", "local")`，请显式使用下表三种已实现的模式之一；`auto` 自动选路未实现，因此不作为可选 `mode` 提供（配置 `mode = "auto"` 会在加载时报 `ConfigError`，CLI 退出码 4）。

| 模式 | 执行链路 | 账本位置 | 防重与保证级别 | 限制与适用场景 |
|---|---|---|---|---|
| `ssh`（默认直连） | 本机系统 `ssh` → 远端 `$HOME/.cache/runledger/rl_agent_<sha>.py`（首次自动通过 SSH stdin 原子安装）→ `sbatch`/`squeue` | **本机 SQLite**：默认 `~/.runledger/clusters/<cluster>/ledger.db` | 本机 SQLite `BEGIN IMMEDIATE` 事务做 Intent 级幂等认领与 `approval_grants` 原子消费；远端对 `<workdir>/.runledger/claims/<token>.lock` 做 `fcntl.flock` 并持久化 token claim JSON；Slurm comment 写入 `rl:<token>`；作业 wrapper 写 `started`/`exited` 回执 | 远端需有 `python3` 和家目录写权限；**不同电脑各自持有不同的本地 SQLite 账本，本地账本之间不共享状态**，跨机防重依赖远端 token flock 与 `rl:<token>` comment 对账 |
| `helper` | 本机 `ssh` → 远端常驻 JSON-RPC helper（`python3 -m runledger.helper` 或自定义 `helper_command`） | 远端 JSON 账本（`ledger_path` 或 helper 默认路径，配 `<ledger>.lock` flock）+ **本机 SQLite** | 远端 helper 按 token 在 JSON 账本中先登记再提交；本机 SQLite 提供意图级复用与跨进程审批；对账结果通过 `_persist_observation` 回写远端 JSON 账本 | **远端需要已部署可 import 的 `runledger`（helper 代码）**；当前 `RunService` 在 helper 模式下的对账以 helper `reconcile`（squeue）+ `receipt` 回执证据融合 |
| `local` | 本机直接调用 `LocalBackend` → 本机 `sbatch`/`squeue`/`scancel` | **本机 SQLite**（同 `ssh`） | 本机 SQLite 事务级原子认领；本机回执与文件检查 | 仅适用于登录节点本身运行 Slurm 客户端的场景 |

本地账本路径优先级（`runledger/service.py` 的 `_default_ledger_path`）：

1. 构造 `RunService(db_path=...)` 显式指定（所有集群共用该库，或测试专用）；
2. 环境变量 `RUNLEDGER_STATE_DIR` → `$RUNLEDGER_STATE_DIR/<cluster>/ledger.db`；
3. 环境变量 `RUNLEDGER_CONFIG_DIR` → `<config_dir>/state/<cluster>/ledger.db`；
4. 默认 `~/.runledger/clusters/<cluster>/ledger.db`。

## 快速上手

### 1. 配置文件

配置文件**默认路径是 `~/.runledger/credentials.toml`**（不是 `~/.config/...`），可用环境变量覆盖：

- `RUNLEDGER_CONFIG_FILE`：直接指定 TOML 文件路径（优先级最高）；
- `RUNLEDGER_CONFIG_DIR`：指定目录，配置文件为其下的 `credentials.toml`。

最小模板（不含真实 IP、密码或私钥内容；认证走系统 SSH agent / 密钥文件 / `~/.ssh/config`）：

```toml
# ~/.runledger/credentials.toml
default = "my-cluster"

[clusters.my-cluster]
# 推荐直接写 ~/.ssh/config 里的 Host 别名；也可以写主机名/IP
host = "your-cluster-alias"
# 不写 user 时，使用 ssh_config 或系统默认用户（即 ssh target 不带 user@ 前缀）
# user = "your_username"
# port = 22
# identity_file = "~/.ssh/id_ed25519"
mode = "ssh"                  # ssh（默认） | helper | local
strict_host_key = true        # true: StrictHostKeyChecking=yes；false: accept-new
# allowed_workdir_root = "/data/your_group"  # 可选：限制允许的远端 workdir 根目录
approval_ttl_sec = 86400      # 审批凭据有效期（秒），默认 86400 = 24 小时
timeout_sec = 30              # 普通查询 SSH 超时（秒）
submit_timeout_sec = 180      # 提交超时（秒）

# helper 模式示例：
# [clusters.helper-cluster]
# host = "helper-cluster-alias"
# mode = "helper"
# ledger_path = "~/.runledger/helper_ledger.json"
# helper_command = "python3 -m runledger.helper"
# sacct_available = false
```

说明：

- `host`、`user` 不能带前导 `-`（防止被解释为 ssh 命令行选项）；`port` 必须是 1..65535 整数；`allowed_workdir_root` 必须是远端绝对 POSIX 路径；未列出的未知字段会导致 `ConfigError`（退出码 4）。
- **密码认证**：代码通过系统 `ssh`（`BatchMode=yes`）连接，不读取 TOML 中的密码字段，请使用 `~/.ssh/config`、ssh-agent 或 `identity_file` 配置免交互密钥认证。
- **不写配置文件也可用**：无配置文件时 `Config.from_defaults()` 内置默认 profile `"429pro"`（`host="429pro"`, `mode="ssh"`，`default_cluster=None`）。对于 `RunService.preview_submit` / `submit` 等写路径 `require_explicit=True`，必须显式传 `cluster=...` 或在配置文件中设置 `default`；只读查询（`status`/`list_jobs`/`doctor`）在未传 `cluster` 且 `default_cluster` 为空时取配置列表第一个集群。CLI 的 `--cluster` 同样可放在子命令前或后。
- 也可在 Python 中传 `Config(clusters={...}, default_cluster=...)` 给 `RunService(config=...)`，或用 `runledger config init` 生成默认配置文件（若文件已存在则不覆盖）。

### 2. Python SDK（RunService）

`RunService` 是线程安全的统一服务。`preview_submit` 只在本地编译计划并把计划快照写入本机 SQLite `approval_grants` 表，**不连接 SSH、不调用 sbatch、不创建 attempt**。

```python
from runledger import RunService, Intent, ResourceSpec, SubmissionPlan

svc = RunService()  # 读取默认配置文件；也可 RunService(config=..., db_path=...)

script = """#!/bin/bash
#SBATCH --job-name=demo
#SBATCH --partition=partCPU
#SBATCH --cpus-per-task=4
echo "compute result" > result.out
"""

# 1. 预览（纯本地编译；返回的最终脚本已含回执 wrapper）
prev = svc.preview_submit(
    cluster="my-cluster",
    job_script=script,
    workdir="/nfs/work/demo-001",       # 必须是远端绝对 POSIX 路径；也可由脚本 #SBATCH --chdir 提供
    resources={"cpu": 4, "memory_gb": 8, "time_limit_min": 60, "partition": "partCPU"},
)
approval_digest = prev["approval_digest"]   # 32 位十六进制字符串；也位于 prev["preview"]["approval_digest"]
print(prev["plan"]["script_sha256"], prev["guarantees"]["cross_client_guarantee"])
# 把 prev["plan"]["script"]、workdir、resources 展示给用户，获得明确批准后再提交：

# 2. 提交（只传 digest；脚本、workdir、资源、expected_artifacts 全部从 SQLite 取回）
sub = svc.submit(approval_digest=approval_digest, cluster="my-cluster")
# sub 关键字段：success, outcome, state, attempt_id, job_id, exit_code, needs_reconcile, warnings, message
# outcome 取值：submitted / reused / rejected / unknown / blocked
# 已消费 digest 重放时幂等返回原 attempt/job：warnings 含 "replayed_approval_digest"，
# outcome 为该 attempt 当前状态对应的名称，sbatch 次数不增加。

if sub["needs_reconcile"]:
    # SUBMISSION_UNKNOWN：绝不换 token 重投！先对账
    rec = svc.reconcile(attempt_id=sub["attempt_id"], cluster="my-cluster")
else:
    st = svc.status(sub["attempt_id"], cluster="my-cluster")   # 也接受数字 job_id 字符串
    if st.get("job_id"):
        rec = svc.reconcile(attempt_id=sub["attempt_id"], cluster="my-cluster")
        if rec["state"] in ("finished_unverified", "completed_unvalidated"):
            val = svc.validate(sub["attempt_id"], cluster="my-cluster")
            # val: validated(bool), artifact_state(VALID/INVALID/EXECUTION_FAILED/...), state(succeeded/...)
```

Python SDK 的另外两种直接提交方式（设计决策 D04：**不强制 `approval_digest`**，但仍走同一套 `claim_with_approval` 原子幂等认领）：

```python
from runledger import Intent, ResourceSpec, SubmissionPlan

intent = Intent(
    command="bash run.sh",
    workdir="/nfs/work/demo-002",
    input_manifest={"in.in": "sha256:..."},
)
res = svc.submit(intent=intent, resources=ResourceSpec(cpu=4, memory_gb=16), cluster="my-cluster")

plan = SubmissionPlan.from_script(script, cluster="my-cluster", workdir="/nfs/work/demo-003")
res2 = svc.submit(plan=plan, cluster="my-cluster")
# 或直接 submit(job_script=script, workdir="/nfs/work/demo-004", cluster="my-cluster")
```

取消同样支持先预览后执行（MCP 强制 digest；SDK `cancel` 默认不强制，可传 `enforce_approval=True` 开启强制）：

```python
cp = svc.preview_cancel("12345", cluster="my-cluster")
cancel_res = svc.cancel(approval_digest=cp["preview"]["approval_digest"], cluster="my-cluster")
```

### 3. 结构化 TOML 提交规格（`submit_spec.toml`）

参考 `examples/submit_spec.toml`。支持三种方式提供脚本内容：直接内嵌 `job_script`、通过 `script` 指定脚本文件路径（相对规格文件目录解析）、或只给 `[intent].command`（或顶层 `command`）让编译器自动生成 Slurm 脚本。

```toml
# submit_spec.toml
[cluster]
name = "my-cluster"
remote_workdir = "/nfs/work/demo-qe"   # intent.workdir 未写时的兜底提示；若显式指定两者必须一致

[intent]
command = "pw.x < pwscf.in > pwscf.out 2>&1"   # 有 job_script 时可省略；有 command 无 job_script 时自动生成脚本
workdir = "/nfs/work/demo-qe"                  # 远端绝对 POSIX 路径，也可用脚本 #SBATCH --chdir=

[intent.input_manifest]
"pwscf.in" = "sha256:REPLACE_WITH_INPUT_HASH"

[[intent.expected_artifacts]]
name = "pwscf_out"
path_pattern = "pwscf.out"
description = "Quantum ESPRESSO 主输出"

[resources]
cpu = 4
memory_gb = 16
gpu_count = 0
# gpu_type = "a100"    # 可选；gpu_count > 0 且未指定 gpu_type/gres 时生成 gpu:<n>，不硬编码 gpu:v100
time_limit_min = 120
partition = "partCPU"
job_name = "demo-qe"
```

`intent_key` 遵循 v2 数据契约：只由 `command`、`workdir`、`input_manifest` 计算（16 位十六进制 SHA-256 前缀），**不包含** `resources`、`time_limit` 或 `expected_artifacts`。修改资源会产生新的 `resource_fingerprint` 但仍属于同一 `intent_key`；修改 `expected_artifacts` 只改变验收口径，不改变 `intent_key`。

## CLI 命令

所有子命令都支持 `--cluster <name>` 和 `--json` 放在子命令**前或后**（例如 `runledger --cluster my-cluster --json status 12345` 与 `runledger status 12345 --cluster my-cluster --json` 等价）。同一命令多次传 `--cluster` 且值冲突时返回退出码 4。不带子命令时打印帮助并返回 0；`--help` / `--version` 返回 0。

| 子命令 | 参数与 flag | 行为与说明 |
|---|---|---|
| `submit` | 位置参数 `spec`（TOML 路径）、`--script PATH`、`--workdir DIR`、`--approval-digest HEX`、`--yes`、`--force`/`--reason`（不支持，传入报 4） | **默认 dry-run 预览**（打印最终包装脚本、`plan_hash`、`script_sha256`、`guarantees` 并返回 0，不提交）。加 `--yes` 按本地幂等计划直接提交（内部走 `RunService.submit(plan=...)`，不强制 digest）；或加 `--approval-digest` 用已批准预览提交（此时不能再传 `spec`/`--script`）。 |
| `status` | `target`（`attempt_id` / `job_id` / `attempt_token` / `intent_key`） | 本机账本命中返回 `tracked_in_local_ledger=true` 及 `live_slurm`（有 job_id 时附带实时查询）；数字 `job_id` 未在本机账本命中时实时查 Slurm，返回 `tracked_in_local_ledger=false` 和 `slurm_state`/`found`。 |
| `list` | `--limit N`（默认 50，须 ≥1）、`--local` | 默认列出集群实时队列（含非 RunLedger/裸 SSH 提交的作业，用 `tracked_in_local_ledger` 和表格 `[RL]`/`[--]` 标记）；`--local` 改列本机 SQLite 账本中的 attempt。 |
| `reconcile` | `target`（`attempt_id` / `attempt_token` / `job_id` / `intent_key`） | 融合队列、退出回执、start 回执与可用时的 `sacct` 证据并写回账本；只读对账不重新提交。 |
| `validate` | `target`（`attempt_id` 或 `job_id`） | 先检查执行状态/非零 `exit_code`，通过后再检查 `expected_artifacts`（存在、非空；远端 ssh 模式还支持检查 sha256/contains 字段，见架构文档）。 |
| `cancel` | `target`（可选，`job_id` 或本账本 `attempt_id`）、`--approval-digest HEX` | CLI `cancel` 默认允许直接按目标取消（`RunService.cancel` 默认 `enforce_approval=False`）；也可传 `preview_cancel` 生成的 digest。ssh 直连模式下先查 `squeue` 确认活跃，执行 `scancel` 后复查确认。 |
| `doctor` | `--local` | 分层自检：本地配置 → 当前进程加载（版本/PID/账本路径）→（不加 `--local` 时）远端 SSH/agent 连通性、`sbatch`/`squeue`/`sacct` 可用性；不试投作业。 |
| `config` | `action` ∈ `init` / `check` / `list` | `init` 生成默认配置；`check` 输出配置路径与集群列表；`list` 输出所有集群配置详情（这三项始终输出 JSON 格式）。 |
| `watch` | `job_ids...`（数字字符串）、`--interval SEC`（默认 15）、`--timeout SEC`（默认 3600） | 批量轮询队列（每轮优先一次 `squeue`），字符串 ID 原样保留；超时不篡改 `QUEUED`/`RUNNING` 事实；消失且无 sacct 证据标为 `needs_reconcile` 而非成功。 |

> 已移除命令：`deliver` 以及从未实现的 `logs`/`collect`/`resolve`/`show`/`artifacts` 空壳命令均已删除，调用会作为非法子命令由 argparse 映射为用法错误退出码 **4**。代码中没有保留其他旧子命令 alias。

### CLI 退出码表

`RunServiceError.exit_code()` 严格由 `kind` 映射：`business`→**1**、`transport`→**2**、`reconcile`→**3**、`usage`→**4**（未知 `kind` 回退 1）。特别注意：**`approval_invalid`、`target_changed`、`approval_required` 的 `kind` 都是 `"usage"`，退出码是 4 而不是 1**（即使 details 里带有 `"state": "BLOCKED"`）。CLI `main()` 额外捕获 `ConfigError`、`PlanError` 返回 4，`QueryFailedError` 等未包装异常经统一兜底返回 2（`internal_error`）。

| 退出码 | 含义 | 实际代码中的典型场景 |
|---|---|---|
| **0** | 成功 / 预览成功 / 只读查询成功 | `submit` dry-run；`submit` 被接受或 `reused`；`status` 查到记录（本机 attempt 或队列中实时作业）；`list` 成功；`reconcile` 执行且 `needs_reconcile=false`（包括 `finished_unverified`/`succeeded`/`queued` 等状态）；`cancel` 返回 `success=true` 且非 reconcile kind（注意 `cancel_requested=true` 但尚未完全确认离开队列时也返回 0，应检查 `confirmed` 字段）；`doctor` `ok=true`；`watch` `all_succeeded=true`；`config` 各 action |
| **1** | 明确业务失败或未找到 | `submit` `outcome="rejected"`（如远端 workdir 不存在/不可写、sbatch 退出码 >0）或 `success=false` 且非未决；digest 重放到 `FAILED`/`REJECTED` 等非成功终态且非未决；`status` 返回 `found=false` 且未跟踪（含本机无记录且实时队列/sacct 均无此 `job_id`）；`reconcile` 对未跟踪目标返回 `found=false`；`cancel` 返回 `success=false` 且非 `cancel_unknown`；`validate` 仅当 `state == "artifact_invalid"` 时返回 1（见下方注意）；`watch` 全部到达终态但非 `all_succeeded` |
| **2** | 传输 / SSH / 连接 / 查询执行失败 | `RunServiceError(kind="transport")`（如 `query_failed`、SSH 连接失败 exit 255、远端 agent 异常、产物检查传输失败 `validate_failed`）；`doctor` 报告 `ok=false`（含 ssh 可连但找不到 `sbatch`）；CLI 未分类异常兜底（`internal_error`） |
| **3** | 结果未决 / 需要对账 / watch 超时 | `submit` 结果为 `SUBMISSION_UNKNOWN`（`needs_reconcile=true`）或同一 intent 被未决 attempt 阻塞（`kind="reconcile"`，含 `outcome="unknown"` 的 blocked）；digest 重放关联到 `SUBMISSION_UNKNOWN`/`NEEDS_RECONCILE`（`needs_reconcile=true`）；`reconcile` 返回 `needs_reconcile=true`（多匹配、job_id 冲突、已知 job_id 离开队列但无回执/sacct、未确认提交且无匹配等）；`cancel` 出现 `cancel_unknown`（`kind="reconcile"`）；`watch` `timed_out` 或 `not all_done` 或含 `SUBMISSION_UNKNOWN`/`NEEDS_RECONCILE` |
| **4** | 用法 / 参数 / 配置 / 计划 / 审批凭据错误 | argparse 未知子命令（含已删除的 `deliver`/`logs`/`show` 等）或非法 flag；`ConfigError` / `PlanError`；`RunServiceError(kind="usage")`：包括 `approval_invalid`（不存在、过期、用途不符、已消费但无关联 attempt、`claim_with_approval` 内 target/用途/过期校验失败）、`target_changed`（预览后 `host`/`user`/`port`/`mode`/`identity_file`/`helper_command`/`ledger_path` 任一变化）、`approval_required`（`enforce_approval=True` 时未传 digest）、`approval_mismatch`（cancel digest 与 job_id 不一致）、`cluster_conflict`、`invalid_argument`、`missing_target`、`ambiguous_submit`、`force_unsupported`、workdir 相对路径/冲突或超出 `allowed_workdir_root` 等 |

> **自动化脚本注意（按代码事实如实说明）**：
> - `validate` 返回码按验收结论给出：产物验收不通过（`INVALID`）或执行失败/非零退出（`EXECUTION_FAILED`）返回 **1**，作业尚未执行结束（`PENDING_EXECUTION`）返回 **3**，通过（`VALID`）或未声明产物（`NONE_DECLARED`）返回 **0**。
> - `reconcile` 返回码反映对账结论：未决/多匹配冲突（`needs_reconcile=true`）返回 **3**，已确认执行失败终态（`failed`/`timeout`/`node_fail`/`cancelled`/`rejected`/`lost`/`artifact_invalid`）返回 **1**，确认在队列或已完成待产物验收返回 **0**。
> - `status` 是只读查询，遵循“查询动作本身成功即返回 0”的惯例（查到作业处于失败状态也返回 0，退出码 1 仅表示该目标未找到）；判断作业成败请查看 `--json` 的 `state` / `slurm_state`，或调用 `validate`。
> - `reconcile` 对**本机账本内**的 attempt 返回 `state="failed"` 且 `needs_reconcile=false` 时，`_cmd_reconcile` 同样返回 **0**（只有 `needs_reconcile=true` 或未跟踪目标 `found=false` 才返回非 0）。
> - 因此写脚本判断作业/产物结果时，请使用 `--json` 并检查 `state`、`validated`、`artifact_state`、`needs_reconcile` 字段，不要只看退出码 0 就假定产物已验收通过。

## MCP 使用说明

### 启动与 `--allow-write`

MCP 使用 stdio 传输，启动命令为 `runledger-mcp` 或 `python -m runledger.mcp`（需安装 `mcp` extra）。`SERVER_NAME = "run-ledger"`，`SERVER_VERSION = "0.1.0"`（同包版本获取逻辑）。

**默认只暴露 6 个只读/预览工具**（`DEFAULT_TOOL_NAMES`）：

| 工具名 | 作用 | 关键参数 |
|---|---|---|
| `rl_list` | 列出集群实时队列作业，含裸 SSH 提交的作业（`tracked_in_local_ledger=false` 如实标注）；`limit` 须在 1..100 | `cluster`, `limit=50` |
| `rl_status` | 按数字 `job_id` 或本机 `attempt_id` 查询状态（只读） | `cluster`, `job_id=""`, `attempt_id=""` |
| `rl_show_intent` | 按 `attempt_id`（UUID）查看本机账本中的 attempt 详情（未跟踪时返回 `not_found` 错误 JSON） | `cluster`, `attempt_id` |
| `rl_doctor` | 分层健康检查（本地配置、进程版本、远端 SSH/agent/sbatch/sacct） | `cluster`, `verify_remote=true` |
| `rl_preview_submit` | 预览提交计划（返回包装后的最终 `job_script`、`script_sha256`、`workdir`、`resources`、`guarantees`、`plan_hash` 和 `approval_digest`；不写远端、不提交） | `cluster`, `job_script=""`, `workdir=""`, `spec_file=""`, `resources_summary=""` |
| `rl_preview_cancel` | 预览取消某个 `job_id`（不执行取消，返回 `approval_digest`） | `cluster`, `job_id` |

通过 `--allow-write` 按需逐项开放写工具（`action="append"` 可重复指定，且代码支持逗号分隔如 `--allow-write submit,cancel`）：

| `--allow-write` 值 | 额外增加的工具 | 约束 |
|---|---|---|
| `submit` | `rl_submit` | **只接受 `cluster` 和 `approval_digest`**（内部 `enforce_approval=True`），拒绝裸脚本；只接受 `rl_preview_submit` 返回的 32 位 hex digest |
| `cancel` | `rl_cancel` | 必须传 `rl_preview_cancel` 生成的 `approval_digest`（`enforce_approval=True`），可选 `job_id` 但必须与 digest 绑定目标一致 |
| `reconcile` | `rl_reconcile` | 按 `target`（attempt_id / token / job_id / intent_key）对账并更新本机账本证据，不提交新作业 |

- **旧 Magpie 残留参数兼容**：传入已废弃实验参数 `--allow-write delivery_submit` 时，MCP server **正常启动**，保持只读预览模式（工具列表仍是默认 6 个，不增加任何写工具），并向 **stderr** 输出 `[runledger-mcp] WARNING: ...` 提示改用 `--allow-write submit`。stderr 警告不影响 stdio JSON-RPC 协议，也不改变退出码。
- 传入其他未知 `--allow-write` 值会在启动时报错并以退出码 **4** 退出。
- MCP 工具内的业务错误（如审批无效、查询失败）以 JSON 字符串返回：`{"success": false, "error": "<code>", "message": "...", ...}`，MCP server 进程本身不因此退出。
- 注意：MCP 默认 6 个工具中**没有** `rl_validate` 或 `rl_reconcile`（后者需 `--allow-write reconcile` 才出现）；产物验收可通过 Python SDK / CLI `validate` 执行。

### MCP client 配置示例

在 MCP 客户端（支持 MCP stdio 的 Agent 客户端）中注册。下面是占位符示例，请替换为你本机的 Python 解释器与配置路径，不要写入真实密码或内网凭据：

```json
{
  "mcpServers": {
    "run-ledger": {
      "command": "python",
      "args": [
        "-m",
        "runledger.mcp",
        "--allow-write",
        "submit",
        "--allow-write",
        "reconcile"
      ],
      "env": {
        "RUNLEDGER_CONFIG_FILE": "C:/Users/your-user/.runledger/credentials.toml",
        "RUNLEDGER_STATE_DIR": "C:/Users/your-user/.runledger/clusters"
      }
    }
  }
}
```

若使用默认 `~/.runledger/credentials.toml` 和默认账本目录，可省略 `env` 字段。推荐默认只读（不加 `--allow-write`），需要提交时再按最小权限加 `"--allow-write", "submit"`。本次整改**不改动用户现有的 Magpie 配置，不重启任何服务、不杀进程**；如果旧 Magpie 配置里残留了 `--allow-write delivery_submit`，新版 server 会按上述只读降级规则正常启动并打印 stderr WARNING，由用户自行决定何时更新配置。

## 向后兼容与废弃时间表

**0.1.x 期间保留可用，但会发出 `DeprecationWarning`（文案明确提示在 `0.2.x` 废弃移除）；到 `0.2.x`（下下个大版本线）才移除。** 新项目请直接使用 `runledger.RunService` / `runledger.SubmissionPlan`、`runledger` CLI 和 `runledger.mcp.server`。

| 旧入口 | 0.1.x 行为 | 替代入口 |
|---|---|---|
| `SlurmJobManagerLedger.submit` / `submit_command` | 保留签名与返回类型（`SubmissionResult` / `job_id` 或 `None`），调用时发 `DeprecationWarning`，内部同样受幂等保护 | `RunService.submit` |
| `SlurmJobManagerLedger.get_or_create_attempt` / `create_attempt` / `create_attempt_if_none_active` | 保留并返回原类型，调用时发 `DeprecationWarning`（`force=True` 仍被拒绝） | `RunService.preview_submit` + `submit` |
| `runledger.mcp.digest_store.DigestStore` | 进程内内存审批表（进程退出即失效），`__init__` 时发 `DeprecationWarning` | SQLite `approval_grants`（通过 `RunService.preview_submit` 自动生成并持久化） |
| `runledger.mcp.service.RunLedgerService` | 旧 MCP 薄封装，初始化时发 `DeprecationWarning` | `runledger.service.RunService` |
| `runledger.mcp.tools` 的 `register_read_tools` / `register_preview_tools` | 注册旧 4+2 工具集（含旧 `rl_preview_submit` 参数形态），注册时发 `DeprecationWarning` | `runledger.mcp.server.build_server`（默认 6 工具 + 按需 `--allow-write`） |
| `runledger.models.SlurmConfig`（`memory` 单位 MB） | 保留 NamedTuple 及 `to_resource_spec()` / `from_resource_spec()` 转换（兼容适配，不报错） | `ResourceSpec`（`memory_gb` 单位 GiB） |

另外，以下旧后端方法作为适配器兼容接口保留在代码中（不主动发 `DeprecationWarning`，新代码不应直接调用）：`SshDirectBackend.sbatch` / `squeue` / `squeue_by_token` / `squeue_by_job_id` / `scancel` / `reconcile_by_token`。包内未公开模块、私有方法（`_` 前缀）和 `runledger.mcp.tools` 内部 coroutine 不属于语义版本稳定性承诺范围。`pyproject.toml` 的 `filterwarnings` 配置为 `error::DeprecationWarning`，但 `tests/conftest.py` 通过 autouse fixture 将默认测试中的 `DeprecationWarning` 设为 `default`，由废弃契约测试（`tests/test_deprecations.py` 等）显式断言警告。

## 离线测试（重要安全边界）

**严禁未经授权运行真实 Canary！** 真实集群 Canary 测试（`tests/test_canary.py`）默认被严格隔离：必须同时显式传 `--canary` 和 `--canary-target <profile>`（且 profile 集合覆盖测试 marker 声明的目标）才会执行；`tests/conftest.py` 对带 `canary` 或 `integration` 标记的用例做运行时 skip 保护。

在**未获集群操作授权**时，只运行以下离线命令（AGENTS.md 安全约束）：

```bash
python -m pytest --ignore=tests/test_canary.py -m "not integration and not canary" -ra
```

环境差异说明：

- 未安装 `mcp` extra 时，`tests/test_mcp.py` 中依赖 `mcp.server.mcpserver.MCPServer` 的用例会自动 skip（纯 `RunService` / CLI 用例仍可运行）；完整 MCP 测试请先 `pip install -e ".[dev,mcp]"`。
- Windows 下没有原生 `fcntl`、POSIX shell 行为和部分本地 shim 测试会自动 skip；建议在 **WSL Ubuntu 或 Linux** 上补跑同一命令，验证 POSIX 本地执行、wrapper `trap EXIT`、回执落盘与 `fcntl.flock` 路径。
- `tests/test_canary_gating.py` 离线验证 Canary 门禁参数组合（12 个参数化用例），不连接集群，包含在上述离线套件内。
- 测试使用临时目录、`FakeSlurm`、`FakeClusterEnv` 与模拟 SSH 传输；测试夹具会把 `HOME` / `RUNLEDGER_CONFIG_FILE` / `RUNLEDGER_STATE_DIR` 指向临时目录，不触碰真实用户账本（`~/.runledger`）。

## 相关文档

- [docs/architecture.md](docs/architecture.md)：架构分层、SubmissionPlan 生命周期、审批威胁模型与 guarantee 分级、状态机与证据优先级、远端 agent 设计。
- [docs/development/v0.1.0-consolidation.md](docs/development/v0.1.0-consolidation.md)：v0.1.0 整合整改清单、Q1–Q6 决策记录、案例问题回流对照表（RL 编号）、测试结果与提交计划。
- 历史记录（只读保留，不代表当前进度）：[docs/development/v0.0.2-todolist.md](docs/development/v0.0.2-todolist.md)、[docs/reviews/v0.0.1-code-review.md](docs/reviews/v0.0.1-code-review.md)。
- 规划契约：[docs/planning/05-core-data-model.md](docs/planning/05-core-data-model.md)（v2 `intent_key` 契约）。

## License

MIT（见仓库根目录 `LICENSE`）。

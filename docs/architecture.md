# RunLedger v0.1.0 架构文档

本文描述 v0.1.0 整合整改后的真实代码结构、契约与保证边界。实现以 `runledger/` 下源码为准；本文与旧规划提案（`docs/planning/17-architecture-refactoring.md` 等）冲突时，以代码事实和本文核对记录为准。

## 1. 设计原则与边界

1. **账本是证据账本，不是工作流引擎**：RunLedger 不编排 DAG、不决定科学计算步骤、不替用户解析复杂软件语义。它只记录并核验四个问题：是否提交、是否完成、产物是否通过通用验收、现在能否重试。
2. **一个核心服务，三个薄壳入口**：`runledger.service.RunService` 是唯一业务服务。Python SDK 直接调用它；CLI（`runledger/cli/__init__.py`）和 MCP（`runledger/mcp/server.py`）只做参数解析、序列化与退出码/错误 JSON 映射。**CLI 和 MCP 绝不各自发明重试策略、审批规则或目标路由规则。**
3. **状态与证据分离**：
   - `slurm_state`：调度器视角的原始状态（`PENDING`、`RUNNING`、`COMPLETED`、`FAILED` 等）；
   - `Attempt.state`：RunLedger 记录的提交尝试生命周期状态（SQLite 存小写 `.value`，JSON/枚举名大写也可被 `AttemptState` 解析）；
   - `artifact_state` / 产物验收状态：对 `expected_artifacts` 的独立判定。
   三者互不替代。调度器 `COMPLETED`（映射为 `COMPLETED_UNVALIDATED`）**不等于**科学产物通过验收。
4. **不可变历史与追加审计**：Intent 与 Attempt 一旦创建不删除。`attempt_states` 表追加每次状态变化与原因（`reason`）；`update_observation` 在单事务内按单调证据规则更新当前状态。
5. **三态提交结果，未知绝不自动重投**：
   - 确认接受（`QUEUED` / `RUNNING` + 合法数字 `job_id`）；
   - 明确拒绝（`REJECTED`：进程确定未进入队列，如 workdir 预检失败、`sbatch` 返回码 >0）；
   - 结果未知（`SUBMISSION_UNKNOWN`：超时、断连、响应解析失败、或 `sbatch` 已返回 job_id 但后续落盘失败）。未知必须按 `attempt_token` / 回执 / 已知 `job_id` **对账**，禁止换 token 重投。
6. **查询失败 ≠ 0 匹配 ≠ 未提交**：队列查询失败抛出 `QueryFailedError` / `SSHBackendError` 或包装为 `RunServiceError(kind="transport")`（退出码 2），绝不伪装成 `matched=0`。`matched=0`（实时队列没查到）也不等于 `NOT_SUBMITTED`。
7. **核心纯标准库**：`runledger` 核心模块（含 `service`、`planning`、`receipts`、`ledger`、`remote_agent`、`helper`、`cli`）不 import `mcp` 或任何第三方包。只有 `runledger.mcp.server` / `service` / `tools` 需要可选依赖 `mcp>=2.3,<3`。

## 2. 模块分层与职责

```text
┌───────────────────────────────────────────────────────────────────────┐
│ 调用方薄壳（薄壳不实现策略）                                           │
│   Python SDK        CLI (runledger)         MCP (runledger-mcp)        │
│   runledger.__init__  runledger/cli/...      runledger/mcp/server.py   │
└──────────────────────────┬────────────────────────────────────────────┘
                           │ 统一委托（plan / digest / status / reconcile）
┌──────────────────────────▼────────────────────────────────────────────┐
│ 核心服务层：runledger.service.RunService                               │
│   预览授权持久化 → 原子审批消费+幂等认领 → 事务外提交 → 单调证据写回      │
│   → 证据融合对账(reconcile) → 产物验收(validate) → 确认式取消 → doctor  │
├──────────────┬───────────────────────┬────────────────────────────────┤
│ 计划编译层   │ 账本持久化层          │ 可插拔网关层（按 profile.mode） │
│ planning.py  │ ledger.py             │ ssh_direct.py (SshDirectBackend)│
│ SubmissionPlan│ SQLite + BEGIN IMMED │ ssh.py        (SSHBackend)      │
│ target_key   │ intents/attempts/     │ local.py      (LocalBackend)    │
│              │ approval_grants/...   │ fake_slurm.py (FakeSlurmBackend)│
├──────────────┴───────────┬───────────┴────────────────────────────────┤
│ receipts.py（脚本包装与回执校验）  │ watcher.py（批量轮询观察器）       │
├──────────────────────────────────┼────────────────────────────────────┤
│ 远端执行端（ssh 直连，无需远端包）│ 远端执行端（helper 模式）          │
│ remote_agent.py（stdlib 自包含） │ helper.py（python3 -m runledger.helper）│
└──────────────────────────────────┴────────────────────────────────────┘
模型层 models.py（Intent / ResourceSpec / Artifact / Attempt / JobRecord / SlurmConfig）
配置层 config.py（ClusterConfig / Config / credentials.toml / 环境变量）
兼容层（0.1.x 保留并发 DeprecationWarning，0.2.x 移除）：
  ledger.SlurmJobManagerLedger 旧方法、mcp.digest_store.DigestStore、
  mcp.service.RunLedgerService、mcp.tools 的 register_read_tools / register_preview_tools
```

| 模块 | 职责 | 关键边界/接口 |
|---|---|---|
| `models.py` | `ResourceSpec`（含 `gpu_type`、`gres` 及 `extra_kwargs`）、`Intent`、`Artifact`、`Attempt`、`AttemptState`、`ArtifactValidationState`、`JobRecord`、`SubmissionResult`、`ReconciliationResult`、`SlurmConfig` | `Intent.__post_init__` 用 `posixpath.normpath` 规范化 POSIX `workdir` 并强制 `PurePosixPath.is_absolute()`；`intent_key()` 只哈希 `{command, workdir, input_manifest}`（canonical JSON 的 SHA-256 前 16 位），不含 `resources`、`expected_artifacts`；`job_id` 统一按字符串处理 |
| `config.py` | `ClusterConfig`、`Config`、`init_config`、路径解析 | `VALID_MODES = ("ssh", "helper", "local")`（`auto` 未实现选路，已从合法值中移除，避免“配置能写、运行必挂”的假口子）；`DEFAULT_APPROVAL_TTL_SEC = 86400.0`；`identity_file` 统一做 `os.path.normpath(os.path.expanduser(...))`；旧 `controlled=True` 字段兼容映射（若为 `True` 且 `mode="ssh"` 则把 `mode` 升级为 `helper`） | 默认 `DEFAULT_CLUSTERS = {}` 不预置任何私有主机**：无配置文件时集群列表为空，`doctor`/查询给出配置指引而不发起任何 SSH；`runledger config init` 写入含通用集群与公开平台 scnet 示例的注释模板；新增可选 profile 字段 `default_partition` 与 `account`。**
| `planning.py` | `SubmissionPlan` 不可变 dataclass；`from_script` / `from_intent` / `from_toml`；`target_key_for`；`_merge_resources_into_script`；`_parse_mem_gb` | 编译阶段零网络、零账本写入、零 attempt 创建；预览即调用 `wrap_script`；校验 `workdir` 与 `--chdir` 一致、`allowed_workdir_root` 限制；显式传入的 `resources`（dict 只取显式键，`ResourceSpec` 取非默认值与已设可选字段）实际合并进最终 `#SBATCH` 指令（缺失补齐、冲突抛 `PlanError`、一致时脚本字节零差异）；`_parse_mem_gb` 按 Slurm 规范将无单位后缀 `--mem` 解释为 MB |
| `receipts.py` | `split_script`、`parse_sbatch_directives`、`wrap_script`、`build_receipt_block`、`validate_receipt_payload` | 统一 CRLF/CR→LF 规范化；包装后的最终脚本在预览与提交间字节一致；回执经临时文件 + `mv -f` 原子落盘 |
| `ledger.py` | `SlurmJobManagerLedger`（SQLite）、`approval_grants`、状态历史 | `claim_with_approval` 用 `BEGIN IMMEDIATE` 单事务完成审批校验/消费与 Intent 幂等认领；`update_observation` 防迟到覆盖与 job_id 冲突；`is_network_like`（`/nfs`、`/mnt`、`//`、UNC 路径或 `RUNLEDGER_SQLITE_OPTIONS` 含 `journal_mode=delete`）自动使用 `journal_mode=DELETE` 而非 WAL，缓解 NFS 上跨主机 WAL 共享内存索引风险 |
| `service.py` | `RunService` 及 `RunServiceError`（`code` / `kind` / `details` / `exit_code()` / `to_dict()`） | `gateway_for` 按集群懒加载并缓存网关，`_build_gateway` 按 `mode` 映射 `ssh`→`SshDirectBackend`、`helper`→`SSHBackend`、`local`→`LocalBackend`；`status` 对已跟踪 attempt 除账本 `state` 外附带 `live_slurm`、实时 `live_slurm_state` 与账本 `slurm_state` |
| `backends/ssh_direct.py` | `SshDirectBackend`（默认 `ssh` 模式网关） | 首次调用 `_ensure_agent()` 依次通过 SSH stdin 原子安装 `rl_agent_<sha16>.py` 与 `run_agent_<sha16>.sh`（解释器选择包装脚本）；后续 `_call_agent` 执行 `ssh <opts> <target> bash -l ~/.cache/runledger/run_agent_<sha16>.sh` 并经 stdin 传 JSON 请求；指定 `identity_file` 时附带 `-o IdentitiesOnly=yes -i <normpath>`；提交错误分类为 `REJECTED` / `SUBMISSION_UNKNOWN`；查询失败或远端包装脚本退出非 0（如无 Python≥3.6 退出 127）抛 `SSHBackendError`（提交路径归为 `SUBMISSION_UNKNOWN` 而非 `REJECTED`） |
| `backends/ssh.py` | `SSHBackend`（`helper` 模式客户端） | 与远端 `runledger.helper` 做 stdin/stdout JSON-RPC；`identity_file` / `ssh_key`（含 `config` dict 中的对应键）映射为 `ssh_key` 并做 `normpath(expanduser(...))`，指定时附加 `-o IdentitiesOnly=yes -i <key>`；暴露 `submit`、`reconcile`、`get_attempt_state`、`scancel`、`sacct_available`、`_call_helper` 等 |
| `backends/local.py` | `LocalBackend`（`local` 模式） | 在本机直接执行 `sbatch`/`squeue`/`scancel`，无 `shell=True`，拒绝选项注入式 job_id |
| `backends/fake_slurm.py` | `FakeSlurmBackend` | 内存模拟调度器（`latency_sec`、确定性时钟、故障注入、`sbatch_calls` 计数），用于离线测试 |
| `remote_agent.py` | 自包含远端一次性执行器、内容寻址安装器与解释器包装脚本生成器 | **远端运行仅需 Python 3.6+ 标准库**（本机仓库源码自身仍需 Python 3.11+ 解析类型语法）；`_self_contained_source()` 用 AST 抽取顶层定义并剥离 `from __future__` 与函数注解；`_run_cmd` 使用 3.6 兼容的 `PIPE` + 字节解码；处理 `ping` / `submit` / `reconcile` / `job_status` / `cancel` / `list` / `artifacts` 七种 action；`remote_agent_installer()` / `remote_agent_wrapper_installer()` 分别生成 agent 与 `run_agent_<sha16>.sh` 安装脚本 |
| `helper.py` | 远端常驻 helper（JSON 账本 + `<ledger>.lock`） | `_SQUEUE_FORMAT` 为 `"%i\|%T\|%P\|%j\|%u\|%k\|%V\|%S\|%e\|%r"`（含 partition/name/user，放在 comment `%k` 之前防竖线冲错位，解析端兼容旧列数）；`_persist_observation` 把 `squeue`/`reconcile`/`state` 唯一匹配结果写回 JSON 账本；`_sacct_available()` 实测 `sacct` 并识别 `"accounting storage is disabled"`；`receipt` action 只读校验回执、不改账本、不推断成功 |
| `watcher.py` | `watch_jobs` / `WatchResult` / `WatchEvent` | 字符串 job_id 全程不转 int；优先每轮一次 `backend.squeue()` 批量查询；只在 `sacct_available` 为真时补查 `sacct_query`；超时不改写已知状态（`timed_out=True`）；队列消失且无 sacct 证据把已知 `QUEUED`/`RUNNING` 标为 `NEEDS_RECONCILE`（非终态，`all_done=False`） |
| `cli/__init__.py` | `_CLIParser`、9 个真实子命令 | 支持全局/子命令前后 `--cluster`、`--json`；argparse 用法错误映射为退出码 4；`--force`/`--reason` 显式拒绝（退出码 4）；只保留 `submit`/`status`/`list`/`validate`/`cancel`/`reconcile`/`doctor`/`config`/`watch` |
| `mcp/server.py` | `build_server`、`run_stdio`、`main`、`DEFAULT_TOOL_NAMES` | 默认 6 个只读/预览工具；`--allow-write` 的 `submit`、`cancel`、`reconcile` 分别精确添加对应单个工具；`delivery_submit` 降级只读并向 stderr 打印 WARNING |
| 兼容层 | `mcp/service.py`、`mcp/digest_store.py`、`mcp/tools/{read_tools,preview_tools}.py` | 0.1.x 保留可用并发出含 `"0.2.x"` 字样的 `DeprecationWarning`；不在新代码路径中被引用 |

## 3. `SubmissionPlan` 生命周期与规范化

### 3.1 三种编译来源

`SubmissionPlan`（`runledger/planning.py`）是 `@dataclass(frozen=True)`，可直接 JSON 序列化，所有来源最终汇聚到 `from_script` 或 `from_intent`：

1. **原始脚本 `from_script(job_script, *, cluster, workdir, resources, ...)`**：
   - `cluster` 默认要求显式给出（`require_explicit_cluster=True`，`from_toml` 可通过规格中的 `cluster` 或 `default` 满足），避免误投默认集群；
   - `resources` 未传时从脚本 `#SBATCH` 指令解析（`cpus-per-task`→`cpu`、`mem`→`memory_gb`、`time`→`time_limit_min`、`partition`、`account`、`qos`、`job-name`、`nodelist`、`gres`）；传入 `resources` 时由 `_merge_resources_into_script` **把显式资源写进最终脚本字节**，确保 `plan.resources` 与提交给 `sbatch` 的 `#SBATCH` 指令一致：
     - `dict`/`Mapping` 只合并显式给出的键（不会以默认 `cpu=1` 覆盖脚本原有 `--cpus-per-task=8`），合并后 `resource_spec` 从最终脚本指令重新解析；
      - `ResourceSpec` 合并非默认值（`cpu != 1`、`memory_gb != 2.0`、`time_limit_min != 60`、`partition` 非空、`gpu_count` 非零）与已设置可选字段（`nodelist`/`account`/`qos`/`job_name`/`gres`/`gpu_type`/`extra_kwargs`），默认值且脚本已声明时以脚本为准；`ResourceSpec` 的 `partition` 默认值为 `""`（不输出 `--partition`，由 Slurm 使用集群默认分区），不绑定任何特定集群的分区名（旧兼容类 `SlurmConfig` 保留 `partCPU` 默认并带 `0.2.x` 废弃警告）；
      - 若脚本与显式 `resources` 均未声明 `partition` / `account`，而目标集群 profile 配置了 `default_partition` / `account`，则自动补齐到 `#SBATCH` 指令（优先级：脚本显式指令 = 显式 `resources` > profile 默认 > Slurm 默认分区）；
     - 脚本未声明的选项追加对应 `#SBATCH --key=value`；与脚本已声明值冲突（`memory_gb` 与 `time_limit_min` 先归一化后比较）抛 `PlanError`，不静默改写；指令无变化时直接返回原始 `job_script` 字节；
     - `_parse_mem_gb` 遵循 Slurm 单位规则：`--mem` **不带单位后缀时为 MB**（`factor = 1/1024`，如 `--mem=32768` = 32 GiB，与 `ResourceSpec.to_sbatch_flags()` 的 `--mem={GiB*1024}` 一致），`K`/`M`/`G`/`T` 分别为 `1/(1024*1024)` / `1/1024` / `1` / `1024`；
   - 未显式传非空 `command` 时，`identity_scope = "script"`，幂等范围按“最终提交脚本字节 SHA-256 + workdir”；显式传入非空 `command` 时 `identity_scope = "command"`，幂等范围按逻辑 `Intent(command, workdir, input_manifest)`。
2. **`Intent + ResourceSpec`（`from_intent` 或 `RunService.preview_submit(intent=...)`）**：
   - 未提供现成脚本时，`_script_from_command` 生成带 `#!/bin/bash`、`#SBATCH` 指令、`set -euo pipefail`、`cd <workdir>`、`bash -lc <command>` 的脚本；
   - 编译后再核对 `plan.intent_key == intent.intent_key()`，不一致抛 `PlanError`。
3. **结构化 TOML（`from_toml`，支持路径、TOML 字符串或 dict）**：
   - 布局兼容 `[cluster]`（字符串或表，表内 `name` / `remote_workdir`）、`[intent]`（`command`、`workdir`、`input_manifest`、数组表 `expected_artifacts`）、`[resources]`；
   - 顶层也接受 `job_script`、`script`（相对 TOML 文件所在目录解析；内存 dict 使用相对路径会报 `PlanError`）、`workdir`、`command`、`input_manifest`、`expected_artifacts`、`env_setup`（字符串列表）；
   - 也兼容顶层 `job_script` 规格（未给 `resources` 表时从脚本指令提取资源）；
   - 若调用方 `cluster` 参数与规格内 `cluster` 名称不一致，抛 `PlanError(code="cluster_conflict")`（退出码 4）。

### 3.2 规范化、哈希与“预览 == 执行字节”

编译顺序保证预览看到的脚本就是将来交给 `sbatch` 的字节：

1. `split_script(script)` 先执行 `script.replace("\r\n", "\n").replace("\r", "\n")`（统一 CRLF 和孤立 CR），拒绝空脚本和 NUL（`\x00`）字节，剥离 shebang、提取首个可执行语句之前的 `#SBATCH`（保留）与 `#SLURM`（忽略）指令行，去掉 body 尾部多余空行。
2. `_resolve_workdir` 按优先级取显式 `workdir`、脚本 `#SBATCH --chdir` 或 `-D`，用 `posixpath.normpath` 规范化并强制为远端绝对 POSIX 路径；两者都给出且规范化后不同则拒绝（`PlanError`）。若配置了 `allowed_workdir_root`，workdir 必须等于该根目录或位于其之下。
3. `wrap_script(job_script, resolved_workdir)` **在编译阶段**就把回执采集 wrapper 写进最终脚本：
   - 若脚本声明了 `--chdir` 且与规范化后的 `workdir` 字符串不同，拒绝；未声明 `--chdir` 时自动追加 `#SBATCH --chdir=<workdir>`；
   - 输出以 `#!/bin/bash` + 原始 `#SBATCH` 指令开头，接着是 `_rl_write_receipt` / `_rl_on_exit` shell 函数与 `trap _rl_on_exit EXIT`，然后用**子 shell `( ... )` 包裹用户 body**，取 `_rl_rc=$?` 并 `exit $_rl_rc`；
   - `original_script_sha256` 记录原始规范化脚本哈希，`script_sha256` 记录**包装后最终脚本**的 SHA-256。
4. 提交时（`remote_agent._do_submit`）**不再修改脚本内容**，而是把最终脚本原样写入 `<workdir>/.runledger/scripts/<attempt_id>.slurm`（换行 `\n`，权限 `0700`），通过命令行参数 `sbatch --parsable --comment rl:<token> --export <base>,RL_ATTEMPT_ID=<aid> <script_path>` 注入运行时变量 `RL_ATTEMPT_ID`。
   - 若原脚本有 `#SBATCH --export=...`，以脚本中的前缀（如 `ALL` 或 `NIL`）为基础合并 `RL_ATTEMPT_ID`，避免覆盖用户原有 export 语义；`_build_export_arg` 校验变量名合法且值不含逗号/换行/NUL。
   - 结果：预览展示的 `script` 与 `script_sha256` 和实际执行的文件**字节完全一致**；`RL_ATTEMPT_ID` 通过环境变量在运行时提供，不改变脚本哈希。

### 3.3 `plan_hash`、`target_key` 与诊断分层

- `plan_hash`（计算属性，不存于 dataclass 字段，`to_dict()` 时附加）：对 `{plan_version(=1), cluster, mode, target_key, workdir, intent_key, identity_scope, resource_fingerprint, expected_artifacts, script_sha256}` 的 canonical JSON（`sort_keys=True`、紧凑分隔符、`ensure_ascii=False`）做 SHA-256。不含凭据和 `plan_hash` 自身。
- `target_key`（`target_key_for(profile)`）：对集群**实际执行目标** `{name, host, user, port, mode, expanduser(identity_file), helper_command, ledger_path}` 的 canonical JSON 做 SHA-256。
  - 预览凭据把 `target_key` 存入 `approval_grants.target_key`，提交时重新计算当前 profile 的 `target_key` 并比对，不一致则拒绝执行旧预览（`code="target_changed"`, `kind="usage"`, 退出码 4，`details={"state": "BLOCKED"}`）。
- `diagnostics` 明确区分四个层次（避免把“本地配置合法”误读为“集群一定能跑”）：
  - `local_config: "ok"` 与 `config_source`（配置文件路径或 `"defaults_or_override"`）；
  - `process_loaded`（mode、host、user、port、strict_host_key）；
  - `remote_verification: "not_checked"`（预览不连 SSH；`doctor` 才做远端检查）；
  - `scheduler_acceptance: "not_observed"`（预览不试投）。

## 4. 审批威胁模型与保证分级

### 4.1 审批凭据的生命周期

- 生成：`preview_submit` 用 `secrets.token_hex(16)` 生成 32 位小写十六进制 `digest`（`_HEX32_RE = ^[0-9a-f]{32}$`）。
- 持久化：`approval_grants` 表（字段：`digest` PK、`cluster`、`action`（`submit` 或 `cancel`）、`target_key`、`spec_json`（提交凭据存完整 `plan` 含最终 `script`；取消凭据存 `job_id`）、`created_at`、`expires_at`、`consumed_at`、`attempt_id`、`status`、`last_error`）。状态从 `PREVIEWED` 流转到 `CONSUMED` / `REUSED` / `CANCEL_CONSUMED` 或 `BLOCKED_PENDING` / `BLOCKED_UNCONSUMED` 等。
- TTL：默认 **86400 秒（24 小时）**，取自 `profile.approval_ttl_sec`（`approval_ttl_sec` 必须 >0），也可在 `preview_submit(ttl_sec=...)` 单次指定（同样必须 >0）。过期判断为 `expires_at <= now_epoch`。
- 原子消费：`ledger.claim_with_approval` 在单个 `BEGIN IMMEDIATE` 事务内完成：
  1. 查 `digest`：不存在 → `approval_invalid`；`action` 与 `expected_action` 不符 → `approval_invalid`；已消费或已绑定 `attempt_id` 且能查到 attempt → 返回 `status_code="replayed"`（幂等重放，不新建 attempt）；已消费但找不到关联 attempt → `approval_invalid`；`expires_at <= now` → `approval_invalid`；`expected_target_key` 不匹配 → `approval_invalid`。
  2. 幂等判定（在同一事务内）：先查活跃 attempt（`_active_attempt`）再查最新 `attempt_number`：
     - `_REUSABLE_STATES = {QUEUED, RUNNING, SUCCEEDED}` → `status_code="reused"`，`UPDATE ... SET status='REUSED', attempt_id=..., consumed_at=... WHERE digest=? AND consumed_at IS NULL` 关联该已有 attempt，不调用调度器；
     - 非 `_RETRY_WITHOUT_FORCE` 状态（`_RETRY_WITHOUT_FORCE` **只包含 `REJECTED` 和 `NOT_SUBMITTED`**）→ `status_code="blocked"`。注意：`failed`、`timeout`、`cancelled`、`completed_unvalidated`、`finished_unverified`、`artifact_invalid`、未决状态等默认都阻止自动重投；其中未决状态（`SUBMISSION_PENDING`/`SUBMISSION_UNKNOWN`/`NEEDS_RECONCILE`）的 blocked 返回 `kind="reconcile"`（退出码 3），其他 `blocked` 返回 `kind="business"`（退出码 1）。digest 标记为 `BLOCKED_PENDING` 或 `BLOCKED_UNCONSUMED`，未真正消费的可在有效期内修正原因后使用。
     - 允许新建时（无历史，或最新为 `REJECTED`/`NOT_SUBMITTED`）：插入 `attempts`（初始 `SUBMISSION_PENDING`）+ `attempt_states` 历史，然后 `UPDATE approval_grants SET consumed_at=?, attempt_id=?, status='CONSUMED' WHERE digest=? AND consumed_at IS NULL`，若 `rowcount != 1` 抛异常使整个事务**回滚认领**，绝不出现“一个 digest 对应两次新建提交”。
- 重放语义：`status_code == "replayed"` 时，`RunService.submit` 返回该 attempt 当前序列化记录，`outcome` 由当前状态映射（`QUEUED`/`RUNNING`→`submitted`，`REJECTED`→`rejected`，`SUBMISSION_UNKNOWN`/`SUBMISSION_PENDING`→`unknown` 且 `needs_reconcile=True` 退出码 3，`SUCCEEDED`/`COMPLETED_UNVALIDATED`→`reused`，其余→`blocked`），`warnings` 包含 **`"replayed_approval_digest"`**，`message` 说明未再次调用调度器；重放到 `QUEUED`/`RUNNING`/`SUCCEEDED` 时 `success=True`（退出码 0），重放到 `FAILED` 等 `blocked` 非未决状态时 `success=False`（退出码 1）。
- 非强制入口：Python SDK `submit(plan=...)` / `submit(intent=..., resources=...)` / `submit(job_script=..., workdir=...)` 和 CLI `submit --yes`（D04 决策）不传 digest 也可提交，但仍调用同一个 `claim_with_approval` 事务获得相同的并发去重与未决阻断保护。MCP `rl_submit` 固定 `enforce_approval=True`，无 digest 时抛 `RunServiceError(code="approval_required", kind="usage")`（MCP 工具捕获后转为 `success=false, error="approval_required"` JSON 字符串；若直接调用 `RunServiceError.exit_code()` 则映射为退出码 4）。

### 4.2 威胁模型：防什么、不防什么

| 威胁场景 | 是否防护 | 机制与边界 |
|---|---|---|
| 手抄脚本 SHA-256 出错、预览脚本与实际执行脚本不一致 | **防** | 凭据存完整 `plan` 快照，提交只传 digest，从库中取出预览时已包装好的脚本；`--export` 传 `RL_ATTEMPT_ID` 不改字节 |
| 用户预览后集群连接目标被改动，拿旧批准误投新集群 | **防** | `target_key` 绑定 host/user/port/mode/identity_file/helper_command/ledger_path，变化即 `target_changed` 拒绝（退出码 4）；`_find_grant` 与传入 `cluster` 也会核对所属集群 |
| 拿 `cancel` 凭据去 `submit`，或拿 `submit` 凭据去 `cancel` | **防** | `expected_action` 校验用途不符直接拒绝 |
| 多个进程/线程同时拿同一 digest 提交 | **防（同一 SQLite 库可见的客户端之间）** | `BEGIN IMMEDIATE` 串行化写事务 + `consumed_at IS NULL` 条件更新原子消费 + Intent 幂等检查 |
| 多 Agent 同时提交同一 Intent（不同预览 digest） | **防（同一本地账本可见范围内）** | 本地 SQLite 按 `intent_key` 复用 `QUEUED`/`RUNNING`/`SUCCEEDED` 或阻塞未决状态；远端 agent 对 `<workdir>/.runledger/claims/<token>.lock` 做 `fcntl.flock` 并对已落盘的 token claim JSON 去重；Slurm comment `rl:<token>` 供按 token 对账 |
| TTL 过期后误用旧 digest | **防** | `expires_at <= now` 直接判 `approval_invalid`（`kind="usage"` 退出码 4）；新预览顺带清理已过期且未关联 attempt 的行 |
| 不同电脑各自运行 RunLedger、各自持有不同本地 SQLite 账本，同时提交**同一逻辑任务** | **部分防，不夸大承诺** | 两台机器的本机 SQLite 之间不共享状态，无法靠本地账本互斥。远端 flock 只对**相同 token** 生效，而不同电脑新建的 attempt 各自生成随机 UUID `attempt_token`（token 不同 flock 不去重），因此跨机独立账本并发提交同一逻辑任务**不能被完全去重**。此时只能靠远端队列实时查询（`list_jobs`/`rl_list`）、comment `rl:<token>`、工作目录与回执做事后对账和人工核对。跨机统一防重的正确部署方式是共用单一权威客户端（或同一远端 helper 账本体系），而非假设多台电脑的本地 SQLite 互相同步 |
| 共享 NFS 上把 SQLite 当跨主机 WAL 库直接双写 | **不作为保证** | 本地账本默认在用户家目录 `~/.runledger/clusters/...`；账本层对 `/nfs`、`/mnt`、UNC 等网络路径自动切 `journal_mode=DELETE` 降低 WAL 跨主机共享内存索引风险，但跨主机共享同一 SQLite 文件并发写仍不是承诺的部署模型 |
| 恶意进程已拥有本机文件系统写权限，直接改 SQLite 文件或替换 `credentials.toml` | **不防** | SQLite 与配置文件的机密性/完整性依赖操作系统文件权限（建议 `~/.runledger` 权限 0700）。审批设计防的是 Agent 误操作、手抄错误与并发竞态，不是同账户下的恶意 root/同用户进程 |
| Agent 用裸 SSH 绕过 RunLedger 提交 | **如实呈现，不拦截** | RunLedger 不能阻止拥有 SSH 权限的 Agent 直接 `ssh sbatch`，但 `list`/`status`/`reconcile` 会把这些作业展示为 `tracked_in_local_ledger=False` 并给出实时 `slurm_state`，防止 Agent 误以为“没提交”而重复提交 |

### 4.3 `plan.guarantees` 字段（准确字段名与取值）

`SubmissionPlan.guarantees` 由 `planning._guarantees_for(mode, identity_scope)` 生成，类型为 `Dict[str, str]`，**恰好包含以下 4 个键**（`preview_submit` 返回结果的顶层 `"guarantees"` 和 `result["plan"]["guarantees"]` 是同一字典）：

| 字段名 | 取值逻辑（按代码原文） |
|---|---|
| `idempotency_scope` | `identity_scope == "command"` 时为 `"逻辑 Intent（command + workdir + input_manifest）"`；`identity_scope == "script"` 时为 `"最终提交脚本字节 SHA-256 + workdir"` |
| `ledger_authority` | `mode` 为 `ssh` 或 `local` 时：`"local_sqlite"`；`mode == "helper"` 时：`"local_sqlite+remote_helper"` |
| `cross_client_guarantee` | `helper`：`"同一远端 helper 账本下跨客户端按 token 去重；客户端本机账本提供意图级复用与对账"`；`local`：`"本机 SQLite 账本在单机/同库客户端间提供意图级原子认领"`；`ssh`（else 分支）：`"本机 SQLite 账本在本机客户端与重启间提供原子认领；跨机器不共享本地账本"` |
| `remote_acceptance` | 固定字符串 `"sbatch 返回 job_id 前先行在本地 SQLite 持久化 attempt token"` |

注意 `remote_acceptance` 的含义是客户端在调用网关 `sbatch` **之前**已在本机 SQLite 落盘 `attempt` 行和 `attempt_token`（状态 `SUBMISSION_PENDING`），因此即使客户端在 `sbatch` 后立刻断连/重启，仍能用本地 token 按 `comment = rl:<token>` 对账找回；它**不代表**远端 agent 一定已经把该 token 写进远端 claim 文件（远端 claim 落盘发生在远端 `_do_submit` 的 flock 临界区内，晚于客户端本地落盘）。

## 5. 状态机、证据优先级与冲突规则

### 5.1 `AttemptState` 分组（`models.py`）

- **提交握手**：`SUBMISSION_PENDING`（已分配 token、未确认提交）、`SUBMISSION_UNKNOWN`（结果未知）、`REJECTED`（调度器/预检明确拒绝，可无 force 重试）、`NOT_SUBMITTED`（主动放弃或本地未提交终态，同样属于 `_RETRY_WITHOUT_FORCE`）。
- **Slurm 执行**：`QUEUED`、`RUNNING`、`SUCCEEDED`（产物验收全部通过后置为此状态）、`COMPLETED_UNVALIDATED`（Slurm 报告 `COMPLETED` 但产物尚未验收）。
- **产物/完成核验**：`ARTIFACT_INVALID`（产物验收未通过）、`FINISHED_UNVERIFIED`（当前代码中：退出回执确认 `exit_code == 0`、执行已结束但产物尚未验收；枚举 docstring 中旧的“无回执”注释是历史文字，实际分支语义以 `service.py` 代码为准）。
- **失败与恢复**：`FAILED`、`TIMEOUT`、`NODE_FAIL`、`CANCELLED`、`LOST`、`NEEDS_RECONCILE`（多匹配、job_id 冲突或已知 job_id 异常消失等需对账裁决的状态；`NEEDS_RECONCILE` **不在** `ledger._TERMINAL_STATES` 中，不会被当作确定终态自动重投，也**不在** `watcher.TERMINAL_STATES` 中，watch 会把它视为未完成继续观察到超时）。

`RunService._outcome_name`（返回给调用方的 `outcome` 字段）映射：
- `QUEUED`/`RUNNING` → `"submitted"`
- `REJECTED` → `"rejected"`
- `SUBMISSION_UNKNOWN`/`SUBMISSION_PENDING` → `"unknown"`
- `SUCCEEDED`/`COMPLETED_UNVALIDATED` → `"reused"`
- 其余（`FINISHED_UNVERIFIED`、`FAILED`、`NEEDS_RECONCILE`、`ARTIFACT_INVALID` 等）→ `"blocked"`

### 5.2 `RunService.submit` 提交后状态判定规则

1. 本地 `claim_with_approval` 成功后（状态 `SUBMISSION_PENDING`，token 已落盘），在**事务外**调用网关提交，不持有 SQLite 写锁跨网络 IO。
2. 网关返回 `REJECTED` → 写 `REJECTED`，返回 `outcome="rejected"`, `success=False`, `kind="business"`（退出码 1）。本地账本中该 `intent_key` 后续允许新建 `attempt_number + 1`。
3. 网关返回带 `job_id` 的结果：**只有当 `submitted_state` 明确为 `QUEUED` 或 `RUNNING` 时才置为排队/运行态**并返回 `outcome="submitted"`（退出码 0）。
   - 若网关返回了 `job_id`（如 helper 已执行 `sbatch` 得到 `42`，但紧接着写 helper JSON 账本失败），`submitted_state` 是 `SUBMISSION_UNKNOWN`：**保持 `SUBMISSION_UNKNOWN`**，把 `job_id="42"` 作为候选证据写入 attempt，`outcome="unknown"`, `success=False`, `needs_reconcile=True`, `kind="reconcile"`（退出码 3）。绝不在此处误标为 `QUEUED`。
4. 网关抛 `SbatchOutcomeUnknown` / `SSHBackendError` / `LocalSlurmError` 或未分类异常，或无 `job_id` 且非明确拒绝 → 写 `SUBMISSION_UNKNOWN`（无 `job_id` 则保留 None），返回 `needs_reconcile=True`, `kind="reconcile"`（退出码 3）。
5. 任何情况下 `submit` **从不**在内部自动发起第二次重试或重新调用网关 `submit`；重复调用 `svc.submit` 由 `claim_with_approval` 看到活跃/未决 attempt 而幂等复用或阻断。

### 5.3 `_reconcile_attempt` 的真实证据与分支（`service.py`）

`RunService.reconcile` 先在本机账本定位 attempt（按 `attempt_id`、UUID `token`、`job_id`、16 位 hex `intent_key` 分派，避免数字 `job_id` 被当成 attempt_id）。命中本机账本时进入 `_reconcile_attempt`：

1. **取证据**（网关层负责查询，传输/查询失败抛 `RunServiceError(code="query_failed", kind="transport")` 退出码 2，不改账本状态）：
   - `ssh` 直连：`SshDirectBackend.reconcile_detail(token, workdir, attempt_id, job_id)` 调远端 agent `reconcile` action。远端 agent 先执行 `squeue`（`SQUEUE_FORMAT = "%i|%T|%P|%j|%u|%k|%V|%S|%e|%r"`，10 列，comment 内 `|` 做了合并容错解析）按精确 `comment == "rl:<token>"` 过滤；并读取 `<workdir>/.runledger/<attempt_id>/receipt.exited.json` 与 `receipt.started.json`（校验 `event_type`、数字 `slurm_job_id`、整数 `exit_code`）。队列 0 匹配时还会用已知 `job_id` 或回执中的 `job_id` 尝试 `_sacct_job(candidate_jid)`（`_sacct_available()` 实测 `sacct` 可执行且未返回 accounting disabled）。
   - `helper` 模式：`SSHBackend.reconcile(token)` 调远端 helper 的 `reconcile`（内部 `squeue` 按 token 匹配，唯一匹配经 `_persist_observation` 写回远端 JSON 账本）；另外通过 helper 的只读 `receipt` action 拉取 `receipts`（`_helper_receipts`）。当前 `RunService` 在 helper 模式走的网关 `reconcile` 只看队列 token 匹配（0 匹配时状态为 `SUBMISSION_UNKNOWN`，`matched=0`），随后由 `_reconcile_attempt` 结合 helper 返回的回执证据进入下面的回执分支。helper 的 `reconcile` 若多匹配（`matched > 1`）同样返回 `job_ids` 列表供写回。
   - `local` 模式 / `FakeSlurmBackend`：`reconcile_by_token(token)` + 本机文件系统 `_local_receipts(workdir, aid)`。
2. **融合与写回分支（按 `_reconcile_attempt` 代码顺序）**：
   - **`matched > 1`（队列多匹配冲突）**：写 `NEEDS_RECONCILE`（`reason` 记录匹配数，保留原 `job_id`），返回 `needs_reconcile=True`（退出码 3）。绝不从多个匹配里随便挑一个。
   - **`matched == 1`（实时队列唯一匹配）**：采用队列返回的 `state`（由 `slurm_state` 映射，如 `PENDING`→`QUEUED`、`RUNNING`→`RUNNING`、`COMPLETED`→`COMPLETED_UNVALIDATED`），写回 `job_id` 和 `slurm_state`；若 `exited` 回执中的 `slurm_job_id` 与该 `jid` 相同，则附带写入回执的 `exit_code`。此分支 `needs_reconcile=False`（`ok` 仅对 `QUEUED`/`RUNNING` 为 True，但不影响 `needs_reconcile`）。即使作业尚在 `squeue` 里显示 `COMPLETED` 但回执 `exit_code != 0`，也会写入该非零 `exit_code`，后续 `validate` 会因 `nonzero_exit` 拒绝判成功。
   - **`matched == 0`（实时队列无匹配）——依次看以下证据**：
     1. **有效退出回执 `exited`（优先于 sacct）**：
        - 若 `exited.slurm_job_id` 与账本已知 `attempt.job_id` **冲突**：写 `NEEDS_RECONCILE` 并在 `reason` 记录冲突说明，**保留原 `attempt.job_id`**，`needs_reconcile=True`（退出码 3）。
        - 否则读取 `ec = int(exited["exit_code"])`：`ec == 0` → 写 `FINISHED_UNVERIFIED`、`exit_code=0`、`slurm_state="EXIT_RECEIPT"`，`needs_reconcile=False`（消息明确“进程退出码为 0，仍需 validate 验收产物”，CLI `reconcile` 返回 0）；`ec != 0` → 写 `FAILED`、`exit_code=ec`、`slurm_state="EXIT_RECEIPT"`，`needs_reconcile=False`，`success=False`（CLI `reconcile` 返回退出码 1 表示已确认执行失败）。
     2. **可用且命中的 `sacct`**：`res["sacct"]["found"] and res["sacct"]["state"]` 成立时，采用 `sacct` 返回的状态、`exit_code` 与 `job_id` 写回（`source="reconcile:sacct"`），`needs_reconcile=False`。
     3. **已确认过的 job_id 从队列消失且无回执/无 sacct**：若 `attempt.job_id is not None` 且当前 `attempt.state in (QUEUED, RUNNING)`，说明一个已确认提交过的作业不在队列了（可能超过 `MinJobAge` 被清理）：写 `NEEDS_RECONCILE`、`slurm_state="NOT_IN_QUEUE"`、保留原 `job_id`，`needs_reconcile=True`（退出码 3）。**绝不把它报成功，也绝不报成 `NOT_SUBMITTED` 诱导重投**。
     4. **其余无任何证据的情况**：写 `SUBMISSION_UNKNOWN`、`slurm_state="NOT_IN_QUEUE"`（若已有候选 `job_id` 由 `update_observation` 保留不丢），`needs_reconcile=True`（退出码 3）。
   - 补充：远端 agent `_do_reconcile` 在队列 `matched == 0` 且存在 `exited` 回执时，远端响应的 `state` 固定填 `"FINISHED_UNVERIFIED"`（源码中该三元表达式两侧都是 `FINISHED_UNVERIFIED`），但 `_reconcile_attempt` 在 `matched == 0` 分支**不直接采用远端 `state`**，而是按 `exited["exit_code"]` 本机判定为 `FINISHED_UNVERIFIED` 或 `FAILED`，因此非零退出仍正确落为 `FAILED`。
   - 对带已知 `job_id` 的未决 attempt 补充说明：如果 `job_id` 不在本机 `attempt.job_id`（例如刚提交得到候选 `job_id=42` 后落为 `SUBMISSION_UNKNOWN`，账本里 `job_id` 已被写入 42 且 `state` 不是 `QUEUED`/`RUNNING`），队列 0 匹配且无回执、无 sacct 命中时会落入上面第 4 条保持 `SUBMISSION_UNKNOWN`，而账本保留 `job_id="42"` 供下次队列重新出现或后续回执生成时找回。在 `test_offline_lifecycle.py` 的 `write_failure` 用例中，恢复磁盘后 helper 的 `reconcile` 按 token 在 `squeue` 中重新找到 `job_id=42`，走 `matched == 1` 分支把状态恢复为 `QUEUED`/`RUNNING`。
   - 单调写回保护（`ledger.update_observation`）：新观测 `job_id` 与账本已有非空 `job_id` 不一致时，强制写 `NEEDS_RECONCILE` 并在 `reason` 记录冲突，**保留原 `job_id`**；已有终态（`ledger._TERMINAL_STATES`）不被非终态观测覆盖（防止迟到对账把已确认结果倒退成 `QUEUED`/`SUBMISSION_UNKNOWN`）。

### 5.4 `validate` 与“非零退出不能被产物覆盖”

`RunService.validate(target, cluster=...)` 顺序严格固定：
1. **执行失败/非零退出优先**：若 `attempt.state in {FAILED, TIMEOUT, NODE_FAIL, CANCELLED, REJECTED, LOST}` 或 `exit_code is not None and int(exit_code) != 0`：
   - 直接返回 `{"validated": False, "artifact_state": "EXECUTION_FAILED", "exit_code": ..., "state": attempt.state.value, ...}`，**不改状态为 `SUCCEEDED`**，即使目录里残留同名的非空半成品文件也绝不判成功。
2. **未声明产物**：若 `expected_artifacts` 为空，返回 `validated=True, artifact_state="NONE_DECLARED"`（不强行把未完成状态改成 `SUCCEEDED`）。
3. **未完成先对账**：若状态为 `QUEUED`/`RUNNING`/`SUBMISSION_PENDING`，先尝试 `reconcile`（捕获 `RunServiceError` 继续用原状态判断）；若仍在 `QUEUED`/`RUNNING`/`SUBMISSION_PENDING`/`SUBMISSION_UNKNOWN` 则返回 `validated=False, artifact_state="PENDING_EXECUTION"`，不做产物终判。
4. **产物检查**：
   - `ssh` 直连：远端 agent `artifacts` action 在 `workdir` 下按 glob 匹配 `path_pattern`（拒绝绝对路径和 `..` 逃逸，只接受解析后位于 `workdir.resolve()` 内部的路径）。无匹配为 `LOST`；文件大小为 0 为 `INVALID`；支持 `sha256` 哈希比对（≤50MB 文件）和 `contains` 文本标记匹配（若提供）；未触发失败规则为 `VALID`。（`RunService.validate` 从账本 `artifacts` 表取 `name` 和 `path_pattern` 传给远端。）
   - `helper` 网关：通过 helper `artifacts` RPC（`helper._action_artifacts`）在**远端机器**上按同样的规则检查 `workdir` 下的产物（相对路径安全校验、glob 匹配、文件非空；无匹配为 `LOST`、空文件为 `INVALID`），不要求远端目录挂载到本机；检查 RPC 本身传输失败时抛 `RunServiceError(code="validate_failed", kind="transport")`（退出码 2），**绝不把传输失败误报为 `LOST`**。
   - `local` 网关：产物就在本机，使用同一套规则的本地检查 `_check_local_artifacts`（无匹配 `LOST`、空文件 `INVALID`）。
   - 检查过程抛异常时返回 `RunServiceError(code="validate_failed", kind="transport")`（退出码 2），**不改动验收状态**。
5. **落状态**：全部产物有效 → `update_observation(..., SUCCEEDED)`（`ledger.update_observation` 允许终态→终态更新，因此 `ARTIFACT_INVALID` 补齐产物后重新 `validate` 可以升级为 `SUCCEEDED`），返回 `validated=True, artifact_state="VALID"`；有无效/缺失 → `update_observation(..., ARTIFACT_INVALID)`，返回 `validated=True`（检查动作已执行）且 `artifact_state="INVALID"`、`state="artifact_invalid"`（CLI `validate` 此时退出码 1）。整个过程只查文件与写账本，**绝不重新提交 sbatch**。

### 5.5 为什么 `watch` 超时与“消失”不能乱改状态

`watcher.py` 独立遵守 ADR-17-04 契约：
- 超时时 `WatchResult.timed_out=True`、`all_done=False`，仍在排队的作业保留 `QUEUED` / `RUNNING` 原值，不篡改成 `SUBMISSION_UNKNOWN`（仅从未查到任何状态且超时的作业在最终结果里记为 `SUBMISSION_UNKNOWN`）；
- 只有进入 `watcher.TERMINAL_STATES`（含 `COMPLETED_UNVALIDATED`、`SUCCEEDED`、`FAILED`、`CANCELLED`、`REJECTED` 等确定终态）才算 `all_done`；`all_succeeded` 仅当 `all_done` 且所有状态属于 `SUCCESS_STATES = {COMPLETED_UNVALIDATED, SUCCEEDED}` 时为真；
- 已知 `QUEUED`/`RUNNING` 从 `squeue` 消失且 sacct 未确认时，转为 `NEEDS_RECONCILE` 且**不**视为完成（`all_done=False`），继续观察直到超时或拿到终态；`CLI watch` 对这种结果返回 3。CLI `watch` 只接受纯数字 `job_id` 参数（非数字参数在本地返回退出码 4），`job_ids` 字符串原样传给后端，全程不转 `int`。

## 6. 非本账本作业（裸 SSH 共存）契约

科研 Agent 可能直接用裸 SSH 在集群上 `sbatch` 提交作业，RunLedger 的本机 SQLite 账本对此一无所知。为了**既不漏报真实 Slurm 作业、也不把“本账本未跟踪”谎报成“未提交”**，`RunService` 遵守以下契约：

- **`tracked_in_local_ledger` 与 `slurm_state`/`state` 正交**：布尔字段只表示“本机 SQLite 账本是否有此 attempt 记录”，不表示 Slurm 队列里有没有。
- `list_jobs`（CLI `list` / MCP `rl_list`）：查询集群当前队列（直连模式远端 agent `list` action 默认按远端当前 `euid` 对应用户名过滤 `squeue --user`；`limit=0` 不截断原始行，服务层再按 `limit` 切片），逐项用 `ledger.find_attempt_by_job_id(str(job_id))` 查本机账本，设置 `tracked_in_local_ledger=True/False` 和关联的 `attempt_id`（未跟踪时为 `None`）。同时保留 `managed_by_runledger`（comment 是否形如 `rl:<uuid>`）字段——**`managed_by_runledger=False` 不等于不能出现在列表里**，裸 SSH 作业同样如实列出。队列查询失败抛 `kind="transport"`（CLI 退出码 2），绝不返回空列表伪装“队列空闲”。
- `status(target)`：
  - 命中本机账本 attempt → 返回 `tracked_in_local_ledger=True`、`resolution`（`attempt_id` / `job_id` / `token` / `intent_key`）、账本生命周期 `state`、账本 `slurm_state`、`expected_artifacts`，并在有 `job_id` 时附带 `live_slurm`（实时队列/sacct 查询结果；若实时查询异常，放在 `live_slurm={"error": ..., "available": False}` 中而不影响账本记录本身的返回）；当 `live_slurm` 成功且返回非空 `slurm_state` 时，额外在顶层给出 `live_slurm_state`（如 `CANCELLED`/`COMPLETING`）。这样取消后账本尚未被 `reconcile` 推进前，调用方不会只看到旧的 `state=queued` 而误判作业未被取消；推进账本生命周期状态仍以 `reconcile` 为标准动作；
  - 纯数字 `target` 未命中本机账本 → 视为 `job_id` 调 `_query_job_live`（直连模式远端 `_do_job_status` 先查 `squeue` 匹配该 `job_id`，找不到再查 `_sacct_job(job_id)`；若都不在，返回 `success=True, found=False, state=None, slurm_state="NOT_FOUND"` 及说明“作业不在实时队列中，且集群未提供可用 sacct 历史记账（不能推断成功/失败或未提交）”）。结果统一附加 `tracked_in_local_ledger=False`, `resolution="job_id"`。只有该查询本身失败时才抛 `query_failed`（退出码 2）。CLI `status` 对 `found=False` 且未跟踪返回退出码 1，绝不返回 `NOT_SUBMITTED` 作为状态字符串。
  - UUID 格式的 `target` 未命中本机账本 → 若集群 `mode == "helper"`，尝试查询远端 helper 账本 `get_attempt_state` 并返回 `resolution="remote_helper_attempt"`, `tracked_in_local_ledger=False`；其余返回 `found=False, state=None, tracked_in_local_ledger=False` 及提示消息。
- `reconcile` 目标不在本机账本时：若是数字 `job_id`，走 `_query_job_live` 实时查询并返回 `tracked_in_local_ledger=False` 与 `note`；若 `mode == "helper"` 且为 UUID，可查远端 helper 记录并同样标 `tracked_in_local_ledger=False`；否则返回 `success=False, found=False, tracked_in_local_ledger=False` 的 JSON（不抛 `NOT_SUBMITTED`）。

## 7. 远端 agent 设计（`ssh` 直连模式）

`mode = "ssh"` 的核心价值：**远端不需要 `pip install run-ledger`，也不常驻守护进程**，只借用远端 **Python ≥ 3.6**（标准库即可）和 Slurm 客户端命令。

### 7.1 自包含源码与内容寻址安装

- `_self_contained_source()` 读取 `runledger/remote_agent.py` 源文件，用 `ast` 只保留顶层的 import、函数定义、指定常量赋值和 `try`（`fcntl` 导入保护），丢弃自引用模板等辅助对象后 `ast.unparse`，并在末尾拼接一段主入口：
  `_req = json.loads(sys.stdin.read())` → `handle_request(_req)` → stdout 输出紧凑 JSON 一行。
  - **老集群 Python 3.6 兼容策略**：仓库源码保留完整的现代 Python 类型注解（本机仍要求 Python ≥3.11），仅在生成远端执行副本时兼容降级：遇到 `from __future__ import annotations`（`ImportFrom.module == "__future__"`）直接跳过；对每个顶层 `FunctionDef` 深拷贝后清空 `returns`、`type_comment` 以及位置/关键字/`*args`/`**kwargs` 参数上的 `annotation`，避免 Python 3.6 解释器在函数定义时求值 `list[str]`、`X | Y` 等 3.9/3.10 类型语法。函数 docstring 里若出现文字 `"from __future__"` 只是普通字符串，不受影响（测试以 AST `ImportFrom` 节点检查为准）。
- **远端 Python 3.6 标准库兼容**：远端 `_run_cmd` 不再使用 Python 3.7 才引入的 `subprocess.run(..., capture_output=True, text=True)`，改为 `stdout=subprocess.PIPE, stderr=subprocess.PIPE` 捕获字节后显式 `decode("utf-8", errors="replace")`，其余仅依赖标准库与 POSIX `fcntl.flock`，因此在 CentOS 7 默认 Python 3.6.8 上可直接运行。
- 首次安装两份内容寻址缓存文件（`<sha>` 均为自包含 agent 源码 UTF-8 字节的 SHA-256 **前 16 位 hex**）到 `$HOME/.cache/runledger/`：
  - `remote_agent_installer()` 返回 `(install_cmd, exec_cmd, sha)`，其中 `install_cmd` 安装 `rl_agent_<sha>.py`；`exec_cmd` 为极简命令 **`bash -l ~/.cache/runledger/run_agent_<sha>.sh`**。
  - `remote_agent_wrapper_installer()` 返回 `(wrap_cmd, wrap_script)`，生成解释器选择包装脚本 `run_agent_<sha>.sh`。
  - 两份安装 shell 命令结构一致：`umask 077; set -eu; d="$HOME/.cache/runledger"; mkdir -p "$d"; f=...; t="$d/.<name>.$$.tmp"; trap 'rm -f "$t"' EXIT; cat > "$t"; chmod 700 "$t"; mv -f "$t" "$f"; trap - EXIT`。内容均经 SSH **stdin** 传给远端 shell（非命令行参数），先写同目录临时文件、`chmod 700`、再 `mv -f` **原子替换**；进程异常退出由 `trap` 清理临时文件；不需要 sudo、不写系统目录。
  - `SshDirectBackend._ensure_agent()` 每个实例用 `_agent_ready` 缓存安装状态，每个 backend 实例最多按顺序执行一次 agent 安装与包装脚本安装（第一步失败则不再执行第二步并抛 `SSHConnectionError`）；不同版本源码因 sha 不同自动使用新文件名，互不覆盖正在运行的旧版本。
- **远端解释器选择包装脚本（`run_agent_<sha>.sh`）**：
  - 脚本内容：加载 `/etc/profile`（`[ -f /etc/profile ] && . /etc/profile >/dev/null 2>&1 < /dev/null || true`），随后按 `python3`、`python3.13` → `python3.8`、`/usr/local/bin/python3`、`/usr/bin/python3` 顺序用 `command -v` 查找候选，并用 `"$cand" -c "import sys; sys.exit(0 if sys.version_info >= (3,6) else 1)"` 实测版本 ≥3.6；若都不可用且存在 `module` 命令，执行 `module -t avail python/3` 配合 `sort -V | tail -n 1` 选出最新 `python/3.x` 模块并 `module load`，再检查加载后的 `python3`；仍失败则向 stderr 输出 `no Python>=3.6 interpreter available on $(hostname)` 并 **`exit 127`**；成功则以 `exec "$PYBIN" "$AGENT"` 替换进程执行 agent。
  - **stdin 隔离保护**：`/etc/profile`、解释器探测命令与 `module` 子命令全部显式重定向 `< /dev/null`。否则若远端 `/etc/profile` 或其调用的脚本里有 `read`（或某些交互式初始化片段读取标准输入），会提前吞掉通过 SSH stdin 发来的 JSON 请求前半段，导致 agent 收到残缺的 JSON 而解析失败。最终 `exec "$PYBIN" "$AGENT"` 保持原始终端 stdin 不变，完整交给 Python agent 读取。
  - **为什么放在远端文件执行，而不是 `bash -lc '内嵌长命令'`**：一方面，多登录节点 HPC（如 scnet 同时存在默认 3.6.8、无 `/usr/bin/python3` 只有 `/usr/local/bin/python3`、以及 module `python/3.8.10` 的节点）需要“循环探测 + 版本判断 + module 回退”的多行 shell 逻辑，直接内嵌进 `ssh host "bash -lc '...'"` 的命令行会产生大量双引号、圆括号、竖线和重定向符；在 Windows 下经过 `cmd.exe` 或 `.cmd` 包装脚本（`%*` 展开）及 ssh 多层参数拼接时极易被转义破坏。另一方面，`bash -l <script_path>` 命令行只含一个普通路径参数（零双引号、零圆括号、零竖线、零重定向符），既由 login shell 加载 `/etc/profile` 获得 `module` 函数和 Slurm PATH，又保证跨平台传输零转义失真。脚本内部把解析到的解释器路径写进本地变量执行，彻底隔离外部引号差异。
- SSH 连接与身份认证选项：
  - 连接参数默认带 `-o BatchMode=yes`、`-o ConnectTimeout=<connect_timeout_sec>`（默认 10s）、`-o StrictHostKeyChecking=yes`（`strict_host_key=False` 时改为 `accept-new`），强制免交互、不偷偷接受陌生主机密钥；`RUNLEDGER_SSH_EXECUTABLE` 环境变量可覆盖 `ssh` 可执行文件路径。
  - 指定 `identity_file` 时，ssh argv 固定附带 `-o IdentitiesOnly=yes -i <identity_file>`，路径在配置与后端初始化时已完成 `normpath(expanduser(...))`。
- 协议传输：
  - 客户端 `_call_agent` 把请求 dict 序列化为 JSON 字符串通过 **stdin** 发送，避免把长脚本塞进 SSH 命令行参数（规避 Linux `ARG_MAX` / Windows 命令行长度限制和 shell 引号注入）；
  - 远端 agent 从 stdin 读取整段 JSON，执行 `handle_request`，向 stdout 输出一行 JSON 响应；远端 `bash -lc` 若打印 profile banner，客户端 `_call_agent` 从 stdout 末尾倒序寻找以 `{` 开头、`}` 结尾且能 `json.loads` 的行，因此兼容前导 banner；

### 7.2 远端 token 认领与 flock 防重

远端 `_do_submit` 流程（全部在远端同一台机器的文件系统上执行）：
1. 参数预检（在拿锁与 `sbatch` **之前**）：
   - `token` / `attempt_id` 必须是合法 UUID，`script` 非空，`workdir` 为绝对路径；
   - **`workdir` 必须已存在且为目录（`is_dir()`）且可写可进入（`os.access(..., W_OK|X_OK)`）**：不存在或不可写直接返回 `state="REJECTED"`, `error_kind="rejected"`, `stage="preflight"`，**完全不调用 `sbatch`（`sbatch` 调用 0 次）**，且 RunLedger 不擅自 `mkdir` 业务目录；
   - 远端 `PATH` 中找不到 `sbatch` 同样预检返回 `REJECTED`（`stage="preflight"`）。
2. 进入 `_token_lock(workdir, token)`：打开 `<workdir>/.runledger/claims/<token>.lock` 并 `fcntl.flock(fd, LOCK_EX)`，把**同一 workdir 下同一 token** 的并发提交串行化。锁内检查对应的 `<token>.json` claim 账本：
   - 已存在且状态为 `QUEUED`/`RUNNING`/`COMPLETED_UNVALIDATED`：直接返回原 `job_id`（`duplicate=True`），不重跑 `sbatch`；
   - 已存在且状态为 `REJECTED`：返回 `REJECTED` 且 `duplicate=True`，不盲目重跑；
   - 已存在但状态为 `SUBMISSION_PENDING`/`SUBMISSION_UNKNOWN`（上次已开始但没确认结果）：返回 `SUBMISSION_UNKNOWN`（`stage="claim_guard"`，`error_kind="unknown"`），**禁止重跑 sbatch**。
3. 首次认领：先把 `state="SUBMISSION_PENDING"` 的 claim JSON 通过 `_atomic_write_json`（`tempfile.mkstemp` 同目录写临时文件 + `fsync` + `chmod 0600` + `os.replace`）落盘，然后写脚本到 `<workdir>/.runledger/scripts/<attempt_id>.slurm`（0700）。
4. 调用 `sbatch --parsable --comment rl:<token> --export <...> <script_path>`（默认内部超时 `max(10, submit_timeout_sec - 30)`）：
   - `returncode == 0` 且 stdout 解析出纯数字 `job_id`（取 `;cluster` 前缀部分）：claim 更新为 `QUEUED` 落盘，返回 `QUEUED` + `job_id`；
   - `returncode == 0` 但输出解析不出数字 `job_id`：claim 置 `SUBMISSION_UNKNOWN` 落盘并返回（“退出码 0 不代表拿到了合法 job_id”）；
   - `returncode > 0`：Slurm `sbatch` 明确拒绝（非零退出码），claim 置 `REJECTED` 落盘并返回（分区/QOS/资源参数不合法导致 `sbatch` 退出码 >0 属于 `REJECTED`，允许用户修正后用同一 `intent_key` 提交新 attempt）；
   - `subprocess.TimeoutExpired`、`OSError`、或 `returncode < 0`（被信号杀死）：结果未知，claim 置 `SUBMISSION_UNKNOWN` 落盘并返回，**绝不重投**。
5. `RunService` 在客户端再次校验网关结果：`SshDirectBackend.submit` 把 agent 响应映射为 `SubmissionResult`（`SSHBackendError` 等传输异常一律归为 `SUBMISSION_UNKNOWN`），最后由 `RunService.submit` 按第 5.2 节规则写入本机 SQLite。

### 7.3 回执采集与“子 shell 隔离 + trap EXIT”原理

科学计算脚本常自带 `set -e` / `set -u` / `set -euo pipefail`，或者自己在脚本里定义了 `trap ... EXIT`。如果直接把回执代码简单拼在用户脚本末尾：
- 用户脚本一旦因 `set -e` 提前失败退出，末尾的回执行根本不会执行；
- 用户脚本内部的 `trap ... EXIT` 会覆盖掉前面注册的 `trap`，导致回执丢失；
- 脚本最后一行的退出码可能被后续清理命令覆盖。

`receipts.wrap_script` 采用以下结构解决这三个问题：

```bash
#!/bin/bash
#SBATCH ...（原样保留，必要时追加 --chdir）

_RL_BASE_DIR=<workdir>/.runledger
_rl_write_receipt() { ... 写 .tmp 后 mv -f 为 receipt.<kind>.json ... }
_rl_on_exit() {
    _rl_rc=$?
    _rl_write_receipt exited "$_rl_rc"
    trap - EXIT
    exit "$_rl_rc"
}
trap _rl_on_exit EXIT
_rl_write_receipt started

(
<用户 body 原样行>
)
_rl_rc=$?
exit $_rl_rc
```

原理说明：
1. **外层 `trap _rl_on_exit EXIT` 在外层 shell 注册**，不在子 shell 内被覆盖。用户 body 在子 shell `( ... )` 中执行，子 shell 继承环境但内部的 `trap` 修改只作用于子 shell 自身，**不会替换外层 shell 的 EXIT trap**。
2. **保留用户真实退出码**：子 shell 执行完（正常结束或用户 `set -e` 中止退出）后，立刻 `_rl_rc=$?` 保存退出码并 `exit $_rl_rc` 让外层 shell 以相同码退出；外层 shell 退出时触发 `_rl_on_exit`，其中先 `_rl_rc=$?` 捕获这个真实退出码，写入 `receipt.exited.json` 后执行 `trap - EXIT` 并显式 `exit "$_rl_rc"`，不会把作业退出码吞成 0。
3. **started / exited 双回执与防串号**：启动时先写 `receipt.started.json`（记录开始时间与 `SLURM_JOB_ID`），退出时写 `receipt.exited.json`（含整数 `exit_code` 与 `SLURM_JOB_ID`）。回执文件路径为 `<workdir>/.runledger/<RL_ATTEMPT_ID>/receipt.{started,exited}.json`；脚本内对 `RL_ATTEMPT_ID` 做了字符白名单过滤（只允许字母数字、`_`、`-`，否则记为 `unknown`，防止路径穿越），写入用 `.receipt.<kind>.$$.tmp` 临时文件后 `mv -f` 原子替换。
4. **回执只是证据之一**：`receipt.exit_code == 0` 只把状态推进到 `FINISHED_UNVERIFIED`（“执行结束，待产物验收”），不会跳过 `validate` 直接把产物标为 `SUCCEEDED`；非零退出回执则明确证明执行失败（`FAILED`），阻止残留半成品文件被误判为成功。

### 7.4 存储拓扑对回执/产物可见性的影响（节点本地盘 vs 共享文件系统）

远端 agent 读取退出回执（`<workdir>/.runledger/<attempt_id>/receipt.*.json`）与产物（`artifacts` action 的 `workdir` glob）时，访问的是**执行该次 SSH 连接的登录节点本地视图**；而回执与产物是由 **Slurm 计算节点**上的作业 wrapper 写入的。这带来一个必须显式理解的存储拓扑约束：

- **跨节点共享文件系统**（如共享 NFS / Lustre / GPFS）：若 `workdir` 位于跨节点共享盘（例如许多 HPC 上为共享的 `/home`、或 `/nfs`、`/scratch` 等共享挂载点，如 scnet 的 `$HOME=/public/home/...`），计算节点写入的回执和产物在登录节点立即可见，`reconcile` 和 `validate` 能正常读取。同理，`~/.cache/runledger/` 缓存在多登录节点共享 `$HOME`（如 scnet）下对后续轮询到的任意登录节点都有效；而在 `$HOME` 不共享的集群上，内容寻址安装会对每台登录节点各自幂等缓存一次（文件名相同则 `mv -f` 覆盖，内容一致无副作用）。
- **登录节点/计算节点本地盘**：若 `workdir` 放在节点本地盘（例如**未做 NFS 共享挂载**的某些私有集群 `/home`、或各登录节点互不共享的 `/tmp`）：
  - 提交预检（`workdir` 存在且可写）与 `sbatch` 在提交时所在的登录节点上检查通过，作业可以成功进入队列甚至 `COMPLETED`；
  - 但计算节点写的 `.runledger/.../receipt.exited.json` 落在**计算节点自己的本地盘**上，提交登录节点上**看不到回执**；产物同样可能在登录节点侧不可见；
  - 若作业离开 `squeue`（例如某些集群 `MinJobAge` 配置较短，队列记录很快被清理）且无 `sacct` accounting 或无可见退出回执，`reconcile` 按第 5.3 节规则将账本如实置为 `NEEDS_RECONCILE` 或保持 `SUBMISSION_UNKNOWN`（`needs_reconcile=True`），**绝不谎报成功，也绝不报成 `NOT_SUBMITTED` 诱导重投**；`status` 也仍会如实展示 `live_slurm_state` 与未决账本状态。
  - **RunLedger 账本（本机 SQLite + 远端回执）不能替代共享文件系统**。使用上必须把业务 `workdir` 放在共享存储目录中；为防止误把作业提交到节点本地盘，应在 profile 中配置 `allowed_workdir_root` 指向共享根目录（例如 `"/nfs"` 或 `"/scratch"`），由 `planning._resolve_workdir` 在编译/预览阶段强制拒绝越界 `workdir`（抛 `PlanError` / CLI 退出码 4）。

## 8. 打包、版本与入口一致性

- 包名 `run-ledger`、导入包 `runledger`，`pyproject.toml` 当前版本为 `0.1.2`，`requires-python = ">=3.11"`，`dependencies = []`，extras：`dev = ["pytest>=7.0", "pytest-cov>=4.0"]`，`mcp = ["mcp>=2.3,<3"]`。
- 代码中版本号以 `runledger/__init__.py` 的 `__version__`（当前 `"0.1.2"`，测试强制断言与 `pyproject.toml` 一致）为单一权威来源：`service._package_version()`、`cli._package_version()` 与 `mcp/server.py` 的 `SERVER_VERSION` 均引用它。这样即使机器上存在旧版本的包安装元数据残留，刚拉取或覆盖部署的新源码也不会在 `--version`/`doctor` 中谎报旧版本号。
- console scripts：`runledger = "runledger.cli:main"`、`runledger-helper = "runledger.helper:main"`、`runledger-mcp = "runledger.mcp.server:main"`。`python -m runledger.mcp` 由 `runledger/mcp/__main__.py` 调 `main()`；`runledger` 包根目录**没有** `__main__.py`，因此不要写 `python -m runledger` 作为 CLI 启动方式。

## 9. 兼容与废弃政策（0.1.x vs 0.2.x）

- **承诺范围**：面向用户的公开 Python 入口（`runledger.RunService`、`runledger.SubmissionPlan`、公开模型类、`SlurmJobManagerLedger` 构造器及下表列出的旧方法）遵守下述时间表；带 `_` 前缀的内部函数、模块内部结构、`runledger.mcp.tools` 内部协程和 SQLite 内部辅助函数不属于公开稳定契约，可在小版本中调整。
- **0.1.x 行为**：下表入口签名与返回结构保持可用，同时发出 `DeprecationWarning`（消息含 `"0.2.x"`）。`pyproject.toml` 虽配置 `filterwarnings = ["error::DeprecationWarning"]`，但 `tests/conftest.py` 的 autouse fixture 将测试中的 `DeprecationWarning` 恢复为 `default`，专门由废弃契约测试断言警告确实发出。
- **0.2.x 计划**：在下下个大版本线（`0.2.x`）移除这些旧入口（届时由新的清理任务统一删除并更新测试，不在 0.1.x 提前破坏用户代码）。

| 0.1.x 保留并发 `DeprecationWarning` 的旧入口 | 0.2.x 替代方案 |
|---|---|
| `SlurmJobManagerLedger.submit` | `RunService.submit` |
| `SlurmJobManagerLedger.submit_command` | `SubmissionPlan.from_toml` / `from_script` + `RunService.submit` |
| `SlurmJobManagerLedger.get_or_create_attempt` | `RunService.preview_submit` |
| `SlurmJobManagerLedger.create_attempt` / `create_attempt_if_none_active` | `RunService` 内部 `claim_with_approval`（业务代码用 `RunService.submit`） |
| `runledger.mcp.digest_store.DigestStore` | SQLite `approval_grants`（`RunService.preview_submit` / `submit(approval_digest=...)`） |
| `runledger.mcp.service.RunLedgerService` | `runledger.service.RunService` |
| `runledger.mcp.tools.register_read_tools` / `register_preview_tools` | `runledger.mcp.server.build_server` / `runledger-mcp` CLI |

`SlurmConfig`（MB 单位 NamedTuple）保留用于旧配置互转，不强制废弃报错；CLI 层面没有废弃保留的旧子命令——`deliver` 与从未实现的 `logs`/`collect`/`resolve`/`show`/`artifacts` 在 0.1.0 直接移除（退出码 4），因为它们属于未发布实验分支的口子或未实现空壳，不属于 v0.0.2 稳定发布接口。

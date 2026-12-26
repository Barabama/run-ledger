# 05 核心数据模型与状态机

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## v0.1.0 实现与 v2 契约对照

> 本节以 v0.1.0 代码事实（`runledger/models.py`、`runledger/planning.py`、`runledger/ledger.py`、`runledger/service.py`、`runledger/remote_agent.py`）为准，记录原提案契约的落地情况与已实现差异，不回改下文历史提案正文。

### 已落地的契约

- **`intent_key`（v2 组成）**：`Intent.__post_init__` 先用 `posixpath.normpath` 规范化 `workdir`（要求为远端绝对 POSIX 路径）；`intent_key()` 仅对 `{"command", "workdir", "input_manifest"}` 做 `sort_keys=True` JSON 序列化后取 SHA-256 前 16 位十六进制。**不含 `resources`（含 `time_limit`）与 `expected_artifacts`**；后两者按 attempt 记录（产物落 `artifacts` 表，`resource_fingerprint` 落 `attempts` 表）。`SubmissionPlan` 编译计划与 `RunService` 复用同一 `intent_key`。
- **`attempt_token` 预落盘（sbatch 前原子提交）**：`attempts.attempt_token` 为 UUID 且带 `UNIQUE NOT NULL` 约束。`ledger.claim_with_approval`（以及兼容层 `_claim_internal`）在独立数据库事务内插入 `state = 'submission_pending'` 的 attempt 行并同步写入 `attempt_states` 历史行，**事务退出提交后才进入事务外的 `_execute_submit` / `sbatch`**；token 通过 Slurm `--comment "rl:<token>"` 传递，用于断线或超时后的对账恢复。
- **SQLite 事务 `BEGIN IMMEDIATE` 认领**：`_get_db_connection(..., immediate=True)` 开启 `BEGIN IMMEDIATE`（Windows 另叠加 `msvcrt` 文件锁）先取写锁。同一事务内完成幂等判定、分配 `attempt_number`（`UNIQUE(intent_key, attempt_number)`）、插入 attempt、追加状态历史与消费审批凭据；调度器调用（`sbatch`）放在事务外，避免长事务持锁，同时禁止结果未知时盲目重投。
- **状态历史表 `attempt_states`**：建表包含 `state_id`（自增 PK）、`attempt_id`（FK）、`state`、`reason`、`recorded_at`；认领与后续状态/观测更新（`update_attempt_state` / `update_observation`）向该表追加历史记录，`attempts.state` 保存当前状态快照。
- **生命周期与验收状态分离**：`AttemptState` 枚举（小写值入库）区分提交握手（`submission_pending` / `submission_unknown` / `rejected` / `not_submitted`）、Slurm 执行（`queued` / `running` / `succeeded` / `failed` / `timeout` / `cancelled` / `node_fail` 等）与验收相关状态（`completed_unvalidated`、`artifact_invalid`、`finished_unverified`）；`ArtifactValidationState`（`unchecked` / `valid` / `invalid` / `lost`）与 `artifacts` 表独立记录产物验收结果。`RunService.validate` 明确非零退出码/失败态优先于残留产物文件存在性。

### v0.1.0 在契约基础上的演进与差异（明确记录）

- **新增 `approval_grants` 表（持久化审批凭据）**：字段为 `digest`（PK）、`cluster`、`action`、`target_key`、`spec_json`、`created_at`、`expires_at`、`consumed_at`、`attempt_id`、`status`（默认 `'PREVIEWED'`）、`last_error`。默认 TTL 为 **86400 秒（24 小时）**（集群 `approval_ttl_sec` 或预览参数可覆盖），跨进程与重启有效。在 `BEGIN IMMEDIATE` 事务内一次性原子消费（`UPDATE ... WHERE digest = ? AND consumed_at IS NULL`）并与 attempt 认领绑定；**重放同一已消费 digest 直接幂等返回其关联的原 attempt（附 `replayed_approval_digest` 警告），绝不再次调用 `sbatch`**。若因 `BLOCKED` 策略未消费，可在有效期内使用。`preview_submit` 预览同时绑定 `target_key`（host/user/port/mode 等连接目标摘要），目标配置变化会拒绝旧批准提交。
- **`attempts` 表新增脚本与观测辅助列**：在原列基础上迁移新增 `script_sha256`、`script_text`（实际提交的包装后最终脚本及其哈希，另有 `idx_attempts_workdir_script` 索引）、`slurm_state`（观测到的原始 Slurm 状态）和 `source`（观测来源，如 submit/observe/reconcile），并配有 `job_records` 缓存表。此外统一服务层新增计划编译 `SubmissionPlan`（含 `plan_hash`、最终包装脚本 `script_sha256` 与 `original_script_sha256`、`guarantees`）。
- **账本归属本机 SQLite，远端只放零依赖 agent 与回执/脚本工作区**：`ssh`（`SshDirectBackend`）与 `local` 模式下权威账本保存在**本机** SQLite（默认路径由 `RUNLEDGER_STATE_DIR` 或 `RUNLEDGER_CONFIG_DIR/state/<cluster>/ledger.db` 决定，缺省 `~/.runledger/clusters/<cluster>/ledger.db`），跨机器不共享本地账本；`ssh` 模式远端**不部署账本数据库**，只按需将零依赖脚本放到 `$HOME/.cache/runledger/rl_agent_<sha>.py`（0700、内容寻址原子替换）执行，并在作业 `<workdir>/.runledger/<attempt_id>/receipt.started.json` 与 `receipt.exited.json` 写入原子回执（脚本工作副本位于 `<workdir>/.runledger/scripts/`）。`helper` 模式才在远端 helper 侧持有 token 账本、本机同时保留意图级账本。下文第 2 节中的 `canonical_payload`、`labels` 列或“远端权威账本”等早期草案字段/布局以实际建表 SQL 与上述实现为准。
- **`resource_fingerprint` 的角色**：`ResourceSpec.fingerprint()` 是 `to_dict()` 规范化 JSON 的 SHA-256 前 16 位，作为 `SubmissionPlan.resource_fingerprint` 写入 `attempts.resource_fingerprint`，用于标识一次提交尝试实际使用的资源规格并在状态结果中返回。它**不参与 `intent_key`，也不作为幂等认领的去重键**——`claim_with_approval` / `_claim_internal` 的活跃与可复用判定只看 `intent_key` 及 attempt 状态（`_active_attempt` / `_REUSABLE_STATES`），不会因资源变化而在同 `intent_key` 下绕过活跃保护自动并行重提。

## 0. 设计原则

1. **状态分离**：Slurm 作业状态（slurm_state） ≠ 提交尝试状态（attempt_state） ≠ 科学产物状态（artifact_state）。
2. **不可变历史**：Intent 和 Attempt 一旦创建不可删除；状态可更新，但每次更新记录时间戳。
3. **幂等性（v2 契约，以本节与 §5.2 为准）**：
- `intent_key` 仅由 `command + workdir + input_manifest + canonical_payload` 构成，**不包含** expected_artifacts（验收口径，按 attempt 记录；用户决定，见 13-open-decisions D-AC）、time_limit、resources、labels、run_id、attempt、timestamp、job_id。
- 相同 intent_key 返回同一记录；重复请求对已有 **活跃/UNKNOWN** 的 attempt 返回原记录并加 warning；其他情况按 §6 表处理。
- 若仅 resources（CPU/GPU/Mem/time_limit/nodelist）变化，`resource_fingerprint` 改变但 `intent_key` 不变。
4. **三态提交结果**：SUBMITTED（确认）/ REJECTED（明确拒绝）/ SUBMISSION_UNKNOWN（无法确定）。
5. **兜底证据**：作业端 receipt 补充，但 Slurm 状态仍权威（receipt 不可用时系统仍可工作）。

## 1. 核心实体

```
ClusterProfile  # 集群配置（连接信息、默认资源、模块初始化）
Intent          # 科学计算任务意图（命令、输入清单、预期产物）
ResourceSpec    # 资源请求（Slurm 参数）
Attempt         # 一次提交尝试（Intent 的一次实例化）
JobRecord       # Slurm 作业记录（Attempt 的 Slurm 视图）
Artifact        # 预期产物（文件列表 + 验收规则）
ArtifactValidationResult  # 验收报告
Receipt         # 作业端回执（started/exited）
RetryPolicy     # 重试策略
```

## 2. SQLite Schema（Ledger）

**表：intents**

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| intent_key | TEXT | PK | sha256(canonical_payload)，幂等标识 |
| created_at | TEXT | NOT NULL | ISO 8601 |
| command | TEXT | NOT NULL | 执行命令（单行或多行脚本） |
| workdir | TEXT | NOT NULL | 工作目录（绝对路径） |
| input_manifest | TEXT | NULL | JSON：{path → hash} |
| expected_artifacts | TEXT | NULL | JSON：[{path, type, checker}] |
| labels | TEXT | NULL | JSON：{key → value}，用户自定义标签 |
| canonical_payload | TEXT | NOT NULL | 规范化 JSON（用于复现 fingerprint） |

**表：attempts**

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| attempt_id | TEXT | PK | UUID v4 |
| intent_key | TEXT | FK → intents | |
| attempt_number | INTEGER | NOT NULL | 该 intent 的第几次尝试（1, 2, ...） |
| attempt_token | TEXT | UNIQUE | UUID，sbatch comment `rl:<token>` |
| created_at | TEXT | NOT NULL | |
| state | TEXT | NOT NULL | SUBMISSION_PENDING / SUBMITTED / REJECTED / SUBMISSION_UNKNOWN / NOT_SUBMITTED |
| job_id | TEXT | NULL | Slurm job ID（SUBMITTED 后填充） |
| resource_spec | TEXT | NOT NULL | JSON：ResourceSpec |
| resource_fingerprint | TEXT | NOT NULL | 资源配置哈希（决定是否为"相同 intent 不同资源"） |
| error_message | TEXT | NULL | REJECTED/SUBMISSION_UNKNOWN 时的错误 |
| updated_at | TEXT | NOT NULL | 最近更新时间 |

索引：`CREATE INDEX idx_attempts_intent_key ON attempts(intent_key);`  
索引：`CREATE INDEX idx_attempts_state ON attempts(state);`  
唯一约束：`UNIQUE(intent_key, attempt_number)`

**表：job_records**

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| job_id | TEXT | PK | Slurm job ID |
| attempt_id | TEXT | FK → attempts | |
| slurm_state | TEXT | NOT NULL | PENDING / RUNNING / COMPLETED / FAILED / TIMEOUT / CANCELLED / NODE_FAIL / OUT_OF_MEMORY / NOT_FOUND |
| start_time | TEXT | NULL | 作业开始时间（Slurm 报告或 receipt） |
| end_time | TEXT | NULL | 作业结束时间 |
| exit_code | INTEGER | NULL | 退出码（COMPLETED 时填充） |
| last_queried_at | TEXT | NOT NULL | 最近 squeue/scontrol 查询时间 |
| raw_slurm_output | TEXT | NULL | scontrol show job 完整输出（可选，调试用） |

索引：`CREATE INDEX idx_job_records_attempt_id ON job_records(attempt_id);`

**表：artifacts**

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| artifact_id | TEXT | PK | UUID |
| attempt_id | TEXT | FK → attempts | |
| path | TEXT | NOT NULL | 相对于 workdir 的路径 |
| expected_type | TEXT | NOT NULL | file / dir / symlink |
| checker_name | TEXT | NULL | 验收器名称（qe_pwscf / vasp_scf / ...） |
| checker_version | TEXT | NULL | 验收器版本 |
| validation_state | TEXT | NOT NULL | NOT_CHECKED / VALID / INVALID / MISSING |
| validation_report | TEXT | NULL | JSON：{message, details, checked_at} |
| file_hash | TEXT | NULL | sha256（若可计算） |
| created_at | TEXT | NOT NULL | |
| updated_at | TEXT | NOT NULL | |

索引：`CREATE INDEX idx_artifacts_attempt_id ON artifacts(attempt_id);`

**表：receipts**（作业端回执）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| receipt_id | TEXT | PK | UUID |
| attempt_id | TEXT | FK → attempts | |
| event_type | TEXT | NOT NULL | started / exited |
| timestamp | TEXT | NOT NULL | ISO 8601（作业内 date -u +%Y-%m-%dT%H:%M:%SZ） |
| payload | TEXT | NULL | JSON：{hostname, pid, exit_code, ...} |
| created_at | TEXT | NOT NULL | helper 写入时间 |

索引：`CREATE INDEX idx_receipts_attempt_id ON receipts(attempt_id);`

**表：retry_policies**（可选，0.2）

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| policy_id | TEXT | PK | UUID 或命名 |
| intent_key | TEXT | FK → intents | |
| max_attempts | INTEGER | NOT NULL | 最多尝试次数 |
| retry_on_states | TEXT | NOT NULL | JSON：['TIMEOUT', 'NODE_FAIL'] |
| backoff_seconds | INTEGER | NULL | 重试延迟（0.3） |

## 3. Python 数据类（`core/models.py`）

```python
from dataclasses import dataclass, field
from typing import Optional, List, Dict, Any
from enum import Enum
import posixpath  # workdir 规范化用远端 POSIX 路径，不能用 Windows 语义

class AttemptState(str, Enum):
    SUBMISSION_PENDING = "submission_pending"  # 预占，sbatch 前
    SUBMITTED = "submitted"                    # sbatch 返回 job_id
    REJECTED = "rejected"                      # sbatch 明确拒绝（非零退出）
    SUBMISSION_UNKNOWN = "submission_unknown"  # sbatch 超时/OSError/未解析
    NOT_SUBMITTED = "not_submitted"            # reconcile 确认未提交

class SlurmState(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"
    CANCELLED = "CANCELLED"
    NODE_FAIL = "NODE_FAIL"
    OUT_OF_MEMORY = "OUT_OF_MEMORY"
    NOT_FOUND = "NOT_FOUND"  # squeue/scontrol 查不到

class ArtifactValidationState(str, Enum):
    NOT_CHECKED = "not_checked"
    VALID = "valid"
    INVALID = "invalid"
    MISSING = "missing"

@dataclass
class ClusterProfile:
    name: str                       # "429pro"
    transport: str                  # "local" / "ssh"
    ssh_host: Optional[str] = None  # "mcmf429@10.144.144.1"
    helper_path: str = "runledger-helper"
    ledger_base: str = "~/.runledger"
    init_script: Optional[str] = None  # "source /usr/share/modules/init/bash"
    default_partition: Optional[str] = None
    default_account: Optional[str] = None

@dataclass
class ResourceSpec:
    job_name: str
    partition: Optional[str] = None
    nodes: int = 1
    ntasks: Optional[int] = None
    ntasks_per_node: Optional[int] = None
    cpus_per_task: Optional[int] = None
    memory: Optional[str] = None      # "96G"
    gpus_per_task: Optional[int] = None
    time_limit: Optional[str] = None  # "24:00:00"
    nodelist: Optional[str] = None
    output: Optional[str] = None      # stdout 文件
    error: Optional[str] = None       # stderr 文件
    dependency: Optional[str] = None  # "afterok:12345"
    account: Optional[str] = None
    qos: Optional[str] = None
    # 未来：constraint, exclusive, ...

    def to_sbatch_args(self) -> List[str]:
        """转换为 sbatch 参数列表"""
        # 实现见代码

    def fingerprint(self) -> str:
        """资源配置哈希（canonicalize + sha256）"""
        # 实现见代码

@dataclass
class Intent:
    intent_key: str                    # sha256
    command: str
    workdir: str
    input_manifest: Optional[Dict[str, str]] = None  # {path → hash}
    expected_artifacts: Optional[List[Dict[str, Any]]] = None
    labels: Optional[Dict[str, str]] = None
    canonical_payload: str = ""       # JSON

    @staticmethod
    def from_command(command: str, workdir: str, **kwargs) -> "Intent":
        """计算 canonical_payload 和 intent_key"""
        # canonicalize: sort keys, 移除动态字段（如 run_id）
        # payload_fingerprint() → intent_key

@dataclass
class Attempt:
    attempt_id: str
    intent_key: str
    attempt_number: int
    attempt_token: str
    state: AttemptState
    resource_spec: ResourceSpec
    resource_fingerprint: str
    job_id: Optional[str] = None
    error_message: Optional[str] = None
    created_at: str = ""
    updated_at: str = ""

@dataclass
class JobRecord:
    job_id: str
    attempt_id: str
    slurm_state: SlurmState
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    exit_code: Optional[int] = None
    last_queried_at: str = ""

@dataclass
class Artifact:
    artifact_id: str
    attempt_id: str
    path: str
    expected_type: str                # "file" / "dir"
    checker_name: Optional[str] = None
    checker_version: Optional[str] = None
    validation_state: ArtifactValidationState = ArtifactValidationState.NOT_CHECKED
    validation_report: Optional[Dict[str, Any]] = None
    file_hash: Optional[str] = None
    created_at: str = ""
    updated_at: str = ""

@dataclass
class ArtifactValidationResult:
    is_valid: bool
    message: str
    details: Optional[Dict[str, Any]] = None
    checked_at: str = ""

@dataclass
class Receipt:
    receipt_id: str
    attempt_id: str
    event_type: str  # "started" / "exited"
    timestamp: str
    payload: Optional[Dict[str, Any]] = None
    created_at: str = ""

@dataclass
class SubmissionResult:
    intent_key: str
    attempt_id: str
    state: AttemptState
    job_id: Optional[str] = None
    existing: bool = False           # True = 返回已有 attempt
    reconcile_required: bool = False  # state=SUBMISSION_UNKNOWN
    error: Optional[str] = None       # REJECTED / 策略拒绝时的原因（ledger 列名 error_message）
    warnings: List[str] = field(default_factory=list)  # 例如"已有作业资源配置不同"

    @property
    def ok(self) -> bool:
        return self.state == AttemptState.SUBMITTED
```

## 4. 状态机

### 4.1 Attempt 状态转换

```
                      ┌──────────────────┐
                      │  (not exist)     │
                      └────────┬─────────┘
                               │ submit_intent
                               ↓
                    ┌─────────────────────┐
        ┌───────────│ SUBMISSION_PENDING  │
        │           └──────────┬──────────┘
        │                      │ sbatch 调用
        │       ┌──────────────┼──────────────┐
        │       ↓              ↓              ↓
        │  ┌─────────┐  ┌────────────┐  ┌──────────────────┐
        │  │SUBMITTED│  │  REJECTED  │  │SUBMISSION_UNKNOWN│
        │  └─────────┘  └────────────┘  └────────┬─────────┘
        │       │                                 │
        │       │                                 │ reconcile_entry
        │       │                           ┌─────┴─────┐
        │       │                           ↓           ↓
        │       │                   ┌─────────────┐  ┌──────────────┐
        │       │                   │  SUBMITTED  │  │NOT_SUBMITTED │
        │       │                   └─────────────┘  └──────────────┘
        │       ↓
        │   (JobRecord 创建，slurm_state 周期更新)
        │
        └───────→ (retry policy 决定：新 attempt 或停止)
```

### 4.2 Slurm 状态（job_records.slurm_state）

```
PENDING → RUNNING → {COMPLETED, FAILED, TIMEOUT, CANCELLED, NODE_FAIL, OUT_OF_MEMORY}
                 ↘ NOT_FOUND (MinJobAge 过期或 squeue 失败)
```

NOT_FOUND ≠ 未提交；需结合 attempt_state 和 receipt 判断。

### 4.2.1 派生生命周期状态（只读视图，不落库为独立真值）

`lifecycle_state` 由 attempt_state + slurm_state + receipt + artifact 计算得出，CLI/MCP 展示用：

| lifecycle_state | 条件 |
|---|---|
| QUEUED / RUNNING | SUBMITTED 且 slurm_state=PENDING / RUNNING |
| SUCCEEDED | slurm_state=COMPLETED（或 FINISHED_UNVERIFIED）且全部 artifact VALID |
| COMPLETED_UNVALIDATED | slurm_state=COMPLETED，artifact 为 NOT_CHECKED |
| ARTIFACT_INVALID | slurm_state=COMPLETED 但存在 INVALID/MISSING artifact |
| FAILED | slurm_state ∈ {FAILED, TIMEOUT, NODE_FAIL, OUT_OF_MEMORY, CANCELLED} |
| FINISHED_UNVERIFIED | slurm_state=NOT_FOUND 且有 exited receipt（记录 exit_code，不推断 COMPLETED） |
| LOST | slurm_state=NOT_FOUND 且无 exited receipt |
| NEEDS_RECONCILE | attempt_state=SUBMISSION_UNKNOWN |
| NOT_SUBMITTED / REJECTED | 对应 attempt_state |

`started`/`exited` receipt 只能补充证据，不能覆盖 Slurm 查询到的状态。

### 4.3 Artifact 验收状态

```
NOT_CHECKED → {VALID, INVALID, MISSING}
            ↓ (重新验收)
           ...
```

VALID：所有 checker 通过 + 文件完整。  
INVALID：checker 失败（如 QE 未输出 `JOB DONE.`）。  
MISSING：预期文件不存在。

### 4.4 Receipt 分工

receipt 分工（不互相替代，不覆盖 Slurm 状态）：

- **Slurm comment**：用于 `squeue --format='%k'` 找回 Job ID；429 上可检索性为 `UNKNOWN`，需经批准的 canary 测试验证。
- **作业脚本 started/exited receipt**：记录作业开始和退出时间，可补充 Slurm 查询（如 `sacct` 不可用时），但不能覆盖 Slurm 状态。
- **Artifact 验收**：判断预期产物（如 `pwscf.out`）是否有效（如是否输出 `JOB DONE.` + 收敛）。结果存入 `artifacts.validation_state`。

## 5. Fingerprint 计算

### 5.1 Intent Fingerprint（intent_key）

**输入**（canonicalize）：

```python
canonical = {
    "fingerprint_version": 1,                       # 算法版本；升级算法时递增，旧 key 不重算
    "command": command if isinstance(command, list) else command.strip(),  # argv 列表优先
    "workdir": posixpath.normpath(workdir),         # 远端 POSIX 绝对路径；不得用 Windows os.path.abspath
    "input_manifest": {k: v for k, v in sorted((input_manifest or {}).items())},  # 相对路径 → sha256
    "intent_salt": intent_salt,                     # 默认 None；用户可显式区分"同内容的不同科学任务"
    # 不包含：expected_artifacts、labels、resources、env_setup、run_id、attempt_number、时间戳、job_id、checker 版本
}
payload = json.dumps(canonical, sort_keys=True, separators=(',', ':'))
intent_key = hashlib.sha256(payload.encode('utf-8')).hexdigest()
```

### 5.2 Resource Fingerprint

```python
resource_canonical = {
    "partition": resource_spec.partition,
    "nodes": resource_spec.nodes,
    "ntasks": resource_spec.ntasks,
    "cpus_per_task": resource_spec.cpus_per_task,
    "memory": resource_spec.memory,
    "gpus_per_task": resource_spec.gpus_per_task,
    "time_limit": resource_spec.time_limit,
    "nodelist": resource_spec.nodelist,
    # 不包含：job_name, output, error (这些不影响"资源身份")
}
# None 值移除
resource_fingerprint = sha256(json(...))
```

**含义**：resource_fingerprint **不进入** intent_key。同一科学任务换资源（核数、内存、节点）仍是同一 intent 的另一个 attempt，用于审计"用什么资源跑的"。`execution_fingerprint` = sha256(resource_fingerprint + module_init + env_setup + helper_version)，记录在 attempt 上，同样不进入 intent_key。

**v2 契约汇总（§0 原则 3、§5.1、§5.2、§6 以此为准）**：

| 变化 | intent_key | resource_fingerprint | 提交行为 |
|---|---|---|---|
| 仅改内存、核数、time_limit、nodelist | 不变 | 改变 | 有活跃/UNKNOWN attempt → 返回原记录 + warning；否则按 §6 表处理 |
| 改 command、input_manifest、workdir | 改变 | 视情况 | 新 intent |
| 仅改 expected_artifacts（验收口径） | 不变 | 不变 | 复用原 attempt，不重提；按新口径重新验收，产物记录写在 attempt 下 |
| 改 labels、job_name、run_id | 不变 | 不变 | 不构成新 attempt |
| 用户 force=True | 不变 | 任意 | 新 attempt（需 reason；活跃/UNKNOWN 时仍拒绝） |

**路径与 identity**：workdir 进入 intent_key（同一命令在不同目录视为不同任务）。若用户提供完整 input_manifest，可在 0.2 提供 `identity="content"` 选项，把 workdir 移出 intent_key；该选项是待批准决策（见 13）。

**文件内容 hash**：input_manifest 由 helper 在远端计算 `sha256`（流式读取，记录 size + mtime 作为缓存键）；客户端传入的 hash 仅作校验。

## 6. 重复提交逻辑（幂等性）

**submit_intent 流程**：

1. 计算 intent_key 和 resource_fingerprint；
2. `BEGIN IMMEDIATE`（串行化同一 ledger 的并发提交）；查 `SELECT * FROM attempts WHERE intent_key=? ORDER BY attempt_number DESC LIMIT 1`；
3. 按最新 attempt 的派生生命周期状态（4.2.1）决定：

| 最新 attempt | 默认行为（force=False） |
|---|---|
| 不存在 | 新 attempt，attempt_number=1 |
| SUBMISSION_PENDING / NEEDS_RECONCILE | **拒绝**，返回 reconcile_required=True；绝不自动重提 |
| QUEUED / RUNNING | 返回已有（existing=True）；资源不同时附 warning |
| SUCCEEDED | 返回已有成功结果（existing=True） |
| COMPLETED_UNVALIDATED | 返回已有，提示先 `validate` |
| ARTIFACT_INVALID / FAILED（FAILED、OUT_OF_MEMORY、CANCELLED） | 拒绝，error 说明原因；需 force 或修改输入 |
| TIMEOUT / NODE_FAIL | 由 RetryPolicy 决定：`retry_on` 含该状态且 `attempt_number < max_attempts` → 新 attempt；否则拒绝 |
| REJECTED / NOT_SUBMITTED | 新 attempt（之前没有作业被接受） |
| FINISHED_UNVERIFIED / LOST | 拒绝，提示先 validate 或人工 resolve |

RetryPolicy 默认 `retry_on=()`（不自动重试），`max_attempts=3`。

**用户明确要求重跑**（force=True）：

创建新 attempt，attempt_number 递增，旧 attempt 与 job_record 不修改。例外：最新 attempt 为 QUEUED/RUNNING 或 NEEDS_RECONCILE 时，force 也拒绝（需先 cancel 或 reconcile），避免同一 intent 同时有两个活跃作业。force 提交写入 `reason` 字段（必填）。

## 7. Reconciliation 细节

**触发条件**：

- attempt_state=SUBMISSION_UNKNOWN
- 或用户手动调 `reconcile_entry(attempt_id)`

**步骤**：

1. 读 attempt_token；
2. `squeue --format='%i|%T|%k' --noheader | grep "rl:<token>"`；
3. 匹配数：
   - 0：保持 SUBMISSION_UNKNOWN。0 匹配不能证明未提交（作业可能已结束并超过 MinJobAge）。再查 receipt 和 `workdir/.runledger/<attempt_id>/`；有 started/exited receipt → 采用 receipt 中的 `SLURM_JOB_ID`；仍无证据 → 只能由人工 `runledger resolve <attempt_id> --as not-submitted --reason ...` 标记 NOT_SUBMITTED；
   - 1：UPDATE attempts SET state=SUBMITTED, job_id=<id>；INSERT job_records；
   - \>1：ERROR → 人工介入（可能因 comment 不唯一或并发提交 bug）。

**MinJobAge 窗口**：429 为 300s，这是 slurmctld 清理已结束作业记录的下限，不是可承诺的恢复窗口（且 429 无 sacct）。超出后 NOT_FOUND ≠ 未提交。有 exited receipt → FINISHED_UNVERIFIED（记录 exit_code，不推断 COMPLETED）；否则 LOST（交 artifact 验收或人工判定）。

## 8. Artifact 验收接口

**核心包提供**：

```python
class ArtifactChecker(ABC):
    @abstractmethod
    def validate(self, workdir: str, artifact: Artifact) -> ArtifactValidationResult:
        """返回 is_valid + message + details"""

class BasicFileChecker(ArtifactChecker):
    def validate(self, workdir, artifact):
        path = os.path.join(workdir, artifact.path)
        if not os.path.exists(path): return ArtifactValidationResult(False, "missing")
        # 可选：hash 校验
        return ArtifactValidationResult(True, "file exists")
```

**科学软件适配器**（单独包）：

```python
# runledger_qe.checkers
class QEPWSCFChecker(ArtifactChecker):
    def validate(self, workdir, artifact):
        # 读 *.out，查找 'JOB DONE.'
        # 检查 convergence achieved
        # 返回 is_valid=True/False + details={final_energy, ...}

# runledger_vasp.checkers
class VASPSCFChecker(ArtifactChecker):
    # 类似
```

注册机制（0.2）：

```python
# core/artifact_registry.py
_CHECKERS: Dict[str, Type[ArtifactChecker]] = {}
def register_checker(name: str, cls: Type[ArtifactChecker]):
    _CHECKERS[name] = cls

def get_checker(name: str) -> ArtifactChecker:
    return _CHECKERS[name]()
```

用户在 expected_artifacts 指定 `{"path": "pwscf.out", "checker": "qe_pwscf"}`；helper 调 `get_checker("qe_pwscf").validate(...)`。

## 9. 兼容性映射（ht-vasp → Run Ledger）

| ht-vasp 概念 | Run Ledger | 说明 |
|---|---|---|
| intent_key | intent_key | 相同 command/workdir/input_manifest → 同一 intent_key（expected_artifacts 不参与）；ht-vasp 旧 key 含 time_limit（配置指纹），需 canonicalize 对齐 |
| state ∈ {planned, submitting, submitted, active, completed, failed, reconcile_required} | attempt_state + slurm_state 分离 | ht-vasp 混在一起 |
| ledger entry | intent + attempt + job_record | 分三表 |
| `--comment=htvasp-intent:{key}` | `--comment=rl:{attempt_token}` | token 粒度更细（attempt 级） |
| artifact marker 文件 | artifacts 表 + checker | marker → structured validation |

旧 ledger 迁移：本机没有真实的旧 JSON Ledger 样本，不设计导入；发现真实样本后再议（13 D06）。旧 key 的构成以 `htvasp/slurm/manager.py`（blob 99157c7，master@6002f2a）为准：配置指纹含 `time_limit`，**不含提交时间戳**（此前文档写作“含提交时间”，已更正）。

**兼容测试依据**：ht-vasp 已有“提交前写 Ledger”和“按 comment 对账”逻辑，`tests/test_slurm_idempotency.py`（blob 92d7328）可作为回归与兼容测试的参照。

**分支核对（只读，2026-12-08）**：`master`=6002f2a、`feat-dfpt-qha`=c2c968a、`feat-tb2j-sqs`=0786b7c 三个分支的 `htvasp/slurm/manager.py`（574 行，blob 99157c7）与幂等测试（blob 92d7328）内容完全一致，`git diff --stat` 在这两处为空。调用点（feat-tb2j-sqs 新增的 KPAR/NCORE 脚本）是否使用 SlurmJobManager 尚未核对，状态 `UNKNOWN`。

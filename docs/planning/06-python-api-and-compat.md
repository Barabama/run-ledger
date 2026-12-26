# 06 Python API 草案与兼容层

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 设计目标

- 核心 API：直接、类型清晰、幂等语义明确。
- 兼容层：保持 ht-vasp 现有调用不变（`SlurmJobManager().submit_command(...) -> str | None`）。
- 分离：Transport（local/ssh）、Scheduler（slurm）、Ledger（SQLite）各自可测试。

## 1. 核心 API（`runledger.client`）

### 1.1 `RunLedgerClient`

```python
from runledger.client import RunLedgerClient
from runledger.models import ClusterProfile, ResourceSpec, Intent, SubmissionResult

# 初始化
client = RunLedgerClient(cluster="429")  # 读 ~/.runledger/clusters.toml 中名为 "429" 的 profile

# 或显式传入
profile = ClusterProfile(
    name="429",
    transport="ssh",
    ssh_host="hpc429",  # ~/.ssh/config 中的 Host 别名；Run Ledger 不保存用户名/密钥
    helper_path="runledger-helper",
    ledger_base="/nfs_hdd/2025/gaominliang/.runledger",
    module_init="source /usr/share/modules/init/bash",
    env_setup=[],  # 例如 ["source <conda>/etc/profile.d/conda.sh", "conda activate qe"]
)
client = RunLedgerClient(profile=profile)
```

### 1.2 提交任务

```python
# 方法 1：直接传资源和命令
result: SubmissionResult = client.submit_intent(
    command="module load vasp/6.4.3 && mpirun -np 48 vasp_std",
    workdir="/nfs_hdd/2025/gaominliang/projects/ht-vasp/run001",
    resources=ResourceSpec(
        job_name="vasp-scf",
        partition="partCPU",
        ntasks=48,
        memory="96G",
        output="slurm-%j.out",
        error="slurm-%j.err",
    ),
    input_manifest={"INCAR": "sha256:...", "POSCAR": "sha256:..."},  # 可选
    expected_artifacts=[
        {"path": "OUTCAR", "type": "file", "checker": "vasp_scf"},
        {"path": "vasprun.xml", "type": "file"},
    ],
    labels={"project": "ht-vasp", "stage": "relax"},
    env_setup=None,  # None = 使用 profile.env_setup；不参与 intent_key，进入 execution_fingerprint
    force=False,  # False：已有 PENDING/RUNNING/VALID 时返回已有；True：显式重算，新建 attempt，不覆盖历史
)

if result.ok:
    print(f"Job submitted: {result.job_id}")
elif result.existing:
    print(f"Job already exists: {result.job_id}, state={result.state}")
elif result.reconcile_required:
    print("Submission result unknown, run reconcile")
else:
    print(f"Submission failed: {result.state}")
```

```python
# 方法 2：先构造 Intent
intent = Intent.from_command(
    command="...",
    workdir="...",
    input_manifest={...},
    expected_artifacts=[...],
    labels={...},
)
result = client.submit_intent_obj(intent, resources=ResourceSpec(...))
```

### 1.3 查询状态

```python
# 单个作业
job_state = client.get_job_state(job_id="12345")
print(job_state.slurm_state)  # SlurmState.RUNNING
print(job_state.start_time)
print(job_state.end_time)

# 批量查询
intents = client.list_intents(state=["active"])  # attempt_state=SUBMITTED + slurm_state ∈ {PENDING,RUNNING}
for intent_key in intents:
    attempts = client.get_attempts(intent_key)
    for att in attempts:
        print(f"{att.attempt_id}: {att.state}, job={att.job_id}")
```

### 1.4 Reconciliation

```python
# 修复 SUBMISSION_UNKNOWN 的 attempt
result = client.reconcile_entry(attempt_id="uuid-...")
# 或批量
client.reconcile_all_unknown()
```

### 1.5 取消任务

```python
client.cancel_job(job_id="12345")
```

### 1.6 Artifact 验收

```python
# 注册 checker（通常在初始化或导入时自动注册）
from runledger.artifact import register_checker
from runledger_vasp.checkers import VASPSCFChecker
register_checker("vasp_scf", VASPSCFChecker)

# 验收
validation_results = client.validate_artifacts(attempt_id="uuid-...")
for artifact_id, result in validation_results.items():
    print(f"{artifact_id}: {result.is_valid}, {result.message}")
```

### 1.7 收集产物（0.2）

```python
# 下载远端产物到本地
client.collect_artifacts(
    attempt_id="uuid-...",
    local_dir="./results/run001",
    files=["OUTCAR", "vasprun.xml"],  # 若 None，下载所有 expected_artifacts
)
```

## 2. CLI（`runledger` 命令）

### 2.1 基础命令

```bash
runledger --version
runledger --cluster 429pro config show  # 显示 ClusterProfile
runledger --cluster 429pro config test  # 测试连接（SSH helper version）
```

### 2.2 提交

```bash
# 从 JSON 文件
runledger --cluster 429pro submit --intent-file intent.json

# intent.json:
{
  "command": "module load vasp/6.4.3 && mpirun -np 48 vasp_std",
  "workdir": "/nfs_hdd/.../run001",
  "resources": {
    "job_name": "vasp-scf",
    "partition": "partCPU",
    "ntasks": 48,
    "memory": "96G",
    "output": "slurm-%j.out",
    "error": "slurm-%j.err"
  },
  "input_manifest": {"INCAR": "sha256:...", ...},
  "expected_artifacts": [{"path": "OUTCAR", "checker": "vasp_scf"}],
  "labels": {"project": "ht-vasp"}
}

# 输出（JSON）：
{
  "ok": true,
  "intent_key": "abc123...",
  "attempt_id": "uuid-...",
  "job_id": "12345",
  "state": "submitted",
  "existing": false
}
```

```bash
# 命令行直接传参（简化场景）
runledger --cluster 429pro submit \
  --command "echo hello" \
  --workdir /tmp/test \
  --job-name test \
  --ntasks 1 \
  --memory 1G \
  --output test.out

# dry-run
runledger --cluster 429pro submit --intent-file intent.json --dry-run
# 输出：intent_key, sbatch 命令预览，不实际提交
```

### 2.3 查询

```bash
# 单个作业
runledger --cluster 429pro status --job-id 12345
# 输出 JSON：{job_id, slurm_state, start_time, end_time, exit_code, ...}

# 列出所有活跃任务
runledger --cluster 429pro list --state active
# 输出 JSON 数组

# 按 intent_key 查询
runledger --cluster 429pro query --intent-key abc123...
```

### 2.4 Reconcile

```bash
runledger --cluster 429pro reconcile --attempt-id uuid-...
runledger --cluster 429pro reconcile --all-unknown
```

### 2.5 取消

```bash
runledger --cluster 429pro cancel --job-id 12345
```

### 2.6 Artifact

```bash
# 验收
runledger --cluster 429pro validate --attempt-id uuid-...
# 输出每个 artifact 的验收结果

# 收集（0.2）
runledger --cluster 429pro collect \
  --attempt-id uuid-... \
  --local-dir ./results \
  --files OUTCAR vasprun.xml
```

## 3. 兼容层（`htvasp.slurm` → `runledger`）

### 3.1 目标

保持现有脚本不变：

```python
from htvasp.slurm import SlurmJobManager

manager = SlurmJobManager()
config = manager.get_cpu_config(job_name="vasp-scf", output_log="slurm.out", ntasks=48, memory="96G")
job_id = manager.submit_command(
    command="module load vasp/6.4.3 && mpirun vasp_std",
    config=config,
    conda_env="htvasp",
    workdir="/nfs_hdd/.../run001",
)
if not job_id:
    print("Submission failed")
else:
    print(f"Submitted: {job_id}")
```

### 3.2 实现（`htvasp/slurm/manager.py`，新实现）

```python
# htvasp/slurm/manager.py (兼容层)
import logging
import os
from runledger.client import RunLedgerClient
from runledger.models import ClusterProfile, ResourceSpec
from dataclasses import dataclass
from typing import Optional, Literal

@dataclass
class SlurmConfig:
    job_name: str
    output: str
    error: str
    memory: str
    nodes: int
    ntasks: int
    ntasks_per_node: Optional[int] = None
    cpus_per_task: Optional[int] = None
    gpus_per_task: Optional[int] = None
    partition: Literal["partCPU", "partGPU"] = "partCPU"
    time_limit: Optional[str] = None
    nodelist: Optional[str] = None
    dependency: Optional[str] = None
    # VASP 专属字段（兼容层保留，但不传给 RunLedger）
    vasp_cmd: str = "vasp_std"
    vasp_gam_cmd: str = "vasp_gam"
    # 新字段（可选）
    conda_env: Optional[str] = None
    module_name: Optional[str] = None

class SlurmJobManager:
    def __init__(self, cluster: str = "429"):
        # 读 ~/.runledger/clusters.toml 中的 profile（ht-vasp 现有代码没有配置文件）
        self._client = RunLedgerClient(cluster=cluster)
    
    def get_cpu_config(
        self,
        job_name: str = "vasp-job",
        output_log: str = "slurm-%j.out",
        ntasks: int = 48,
        memory: str = "20G",
        **kwargs,
    ) -> SlurmConfig:
        return SlurmConfig(
            job_name=job_name,
            output=output_log,
            error=output_log.replace('.out', '.err'),
            memory=memory,
            nodes=1,
            ntasks=ntasks,
            partition="partCPU",
            **kwargs,
        )
    
    def get_gpu_config(
        self,
        job_name: str = "vasp-gpu",
        output_log: str = "slurm-%j.out",
        ntasks: int = 1,
        gpus_per_task: int = 1,
        memory: str = "20G",
        **kwargs,
    ) -> SlurmConfig:
        return SlurmConfig(
            job_name=job_name,
            output=output_log,
            error=output_log.replace('.out', '.err'),
            memory=memory,
            nodes=1,
            ntasks=ntasks,
            gpus_per_task=gpus_per_task,
            partition="partGPU",
            **kwargs,
        )
    
    def submit_command(
        self,
        command: str,
        config: SlurmConfig,
        conda_env: Optional[str] = None,
        workdir: str = ".",
    ) -> Optional[str]:
        """兼容接口：返回 job_id (str) 或 None"""
        # 转换 SlurmConfig → ResourceSpec
        resources = ResourceSpec(
            job_name=config.job_name,
            partition=config.partition,
            nodes=config.nodes,
            ntasks=config.ntasks,
            ntasks_per_node=config.ntasks_per_node,
            cpus_per_task=config.cpus_per_task,
            memory=config.memory,
            gpus_per_task=config.gpus_per_task,
            time_limit=config.time_limit,
            nodelist=config.nodelist,
            output=config.output,
            error=config.error,
            dependency=config.dependency,
        )
        
        # conda 通过 env_setup 注入（非登录 shell 需先 source conda.sh，见 6.3 订正）
        env_setup = list(self._client.profile.env_setup)
        if conda_env:
            env_setup.append(f"conda activate {conda_env}")
        
        # 调用 RunLedger
        result = self._client.submit_intent(
            command=command,
            workdir=os.path.abspath(workdir),
            resources=resources,
            env_setup=env_setup,
            labels={"source": "htvasp_compat"},
        )
        
        # 映射结果
        if result.ok or result.existing:
            return result.job_id  # str
        elif result.state == "rejected":
            # 旧行为：失败返回 None，记日志
            logging.error("Job submission rejected: %s", result.error)
            return None
        elif result.reconcile_required:
            # 新行为：SUBMISSION_UNKNOWN → 返回 None，但记录 attempt_id 供 reconcile
            logging.warning("Submission result unknown, attempt_id=%s; run `runledger reconcile`", result.attempt_id)
            # 可选：在某处记录 attempt_id，让用户稍后 reconcile
            return None
        else:
            return None
    
    def cancel_job(self, job_id: str) -> bool:
        try:
            self._client.cancel_job(job_id)
            return True
        except Exception as e:
            logging.error("Cancel failed: %s", e)
            return False
    
    def get_job_status(self, job_id: str) -> Optional[str]:
        """返回 Slurm 状态字符串（大写），或 None"""
        try:
            state = self._client.get_job_state(job_id)
            return state.slurm_state.value  # "RUNNING"
        except Exception:
            return None
    
    def is_job_completed(self, job_id: str) -> bool:
        """旧接口：查不到作业→False（不再误判为 True）"""
        status = self.get_job_status(job_id)
        return status == "COMPLETED"
```

### 3.3 迁移注意事项

- **语义变化**：旧版"查不到作业 == 已完成"是错的，新版改为 False。若有脚本依赖该行为（unlikely），需手动修正。
- **SUBMISSION_UNKNOWN**：新行为返回 None，但在日志/属性中可见 `attempt_id`；旧代码若只检查 `if not job_id` 仍正常，但 Agent 可通过额外接口（`manager._client.reconcile_entry(...)`）恢复。
- **配置文件**：兼容层读 `~/.runledger/clusters.toml` 中名为 `429` 的 profile（ht-vasp 现有代码没有配置文件，无需迁移）。
- **不破坏**：旧代码无需修改导入（`from htvasp.slurm import SlurmJobManager`）；底层换成 RunLedger。

## 4. Transport 抽象（内部）

```python
# runledger/core/transport.py
from abc import ABC, abstractmethod
from typing import Dict, Any

class Transport(ABC):
    @abstractmethod
    def execute_helper_command(
        self, cluster: str, subcommand: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        返回: {"ok": bool, "result": {...} | "error": "..."}
        异常: TransportError（连接失败等）
        """

class LocalTransport(Transport):
    def execute_helper_command(self, cluster, subcommand, payload):
        import subprocess, json
        cmd = ["runledger-helper", "--cluster", cluster, subcommand]
        result = subprocess.run(
            cmd,
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0:
            return {"ok": False, "error": result.stderr}
        return json.loads(result.stdout)

class SSHTransport(Transport):
    def __init__(self, ssh_host: str, helper_path: str = "runledger-helper"):
        self.ssh_host = ssh_host
        self.helper_path = helper_path
    
    def execute_helper_command(self, cluster, subcommand, payload):
        import subprocess, json
        cmd = [
            "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
            self.ssh_host,
            self.helper_path, "--cluster", cluster, subcommand,
        ]
        result = subprocess.run(
            cmd,
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0:
            # 区分 SSH 连接失败 vs helper 返回错误
            if "ssh:" in result.stderr.lower() or result.returncode == 255:
                raise TransportError(f"SSH connection failed: {result.stderr}")
            return {"ok": False, "error": result.stderr}
        return json.loads(result.stdout)
```

## 5. Scheduler 抽象（内部，0.3）

```python
# runledger/core/scheduler.py
class SlurmScheduler:
    def submit(self, job_spec: JobSpec) -> SubmitResult:
        # sbatch ...
    
    def query_state(self, job_id: str) -> SlurmState:
        # squeue / scontrol
    
    def cancel(self, job_id: str):
        # scancel

# 未来：class PBSScheduler(Scheduler)
```

## 6. 配置文件（TOML，标准库 `tomllib`）

为满足"核心只用标准库"，配置用 TOML（Python ≥ 3.11 自带 `tomllib`，只读）。不使用 YAML（需要 PyYAML）。

```toml
# Windows: %USERPROFILE%\.runledger\clusters.toml
[clusters.429]
transport = "ssh"
ssh_host = "hpc429"            # 指向 ~/.ssh/config 中的 Host 别名，不在此写密钥
helper_path = "runledger-helper"   # 429pro 上的实际路径待部署时确定
init_script = "source /usr/share/modules/init/bash"
default_partition = "partCPU"
# nodelist 不设默认值：普通 CPU 任务交给 Slurm 选择

[clusters.fake]
transport = "local"
scheduler = "fake"               # 测试用 FakeSlurm
```

```python
import tomllib
from pathlib import Path

def load_cluster_profile(name: str) -> ClusterProfile:
    path = Path.home() / ".runledger" / "clusters.toml"
    with path.open("rb") as f:
        data = tomllib.load(f)
    return ClusterProfile(name=name, **data["clusters"][name])
```

Ledger 路径不在客户端配置：由 helper 在 429pro 端决定（见 08），客户端无法也不应直接打开它。

> 订正：本文早期草稿提到兼容层读取 `~/.htvasp/slurm.yaml`。经核查两份 ht-vasp 源码都没有这个配置文件，该说法作废。兼容层默认使用 `clusters.toml` 中名为 `429` 的 profile。

> 订正：兼容层中 `conda activate {env}` 在非登录 shell 中不可用，需先 `source <conda>/etc/profile.d/conda.sh`。conda 路径属于集群配置，应放入 ClusterProfile 的 `env_setup` 列表，而不是写死在兼容层。

## 7. 测试 API

```python
# tests/test_client.py
def test_submit_intent_idempotent(fake_client):
    result1 = fake_client.submit_intent(command="echo 1", workdir="/tmp", resources=...)
    result2 = fake_client.submit_intent(command="echo 1", workdir="/tmp", resources=...)
    assert result1.intent_key == result2.intent_key
    assert result2.existing is True
    assert result2.job_id == result1.job_id

def test_submission_unknown_reconcile(fake_client, monkeypatch):
    # mock sbatch 超时
    monkeypatch.setattr("subprocess.run", lambda *args, **kw: raise_timeout())
    result = fake_client.submit_intent(...)
    assert result.state == "submission_unknown"
    
    # mock squeue 找到作业
    monkeypatch.setattr(..., return_squeue_with_token)
    reconcile_result = fake_client.reconcile_entry(result.attempt_id)
    assert reconcile_result.state == "submitted"
```

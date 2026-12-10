"""
Run Ledger：面向 Python 科学计算生态的轻量、可追溯 Slurm 作业生命周期管理工具

设计理念：
- 不耦合具体科学框架（ASE、pymatgen、VASP、QE 等）
- 专注作业意图、提交、状态、恢复和产物验收
- 支持 AI Agent 参与计算工作流
- 轻量依赖（stdlib-only 核心）
- 完整的幂等性和审计日志

核心概念：
- Intent: 计算意图（命令、工作目录、输入清单、预期产物）
- Attempt: 一次提交尝试（带唯一 token 以支持对账和恢复）
- ResourceSpec: Slurm 资源配置
- SlurmJobManagerLedger: 分布式账本（SQLite on 429pro，Windows 通过 SSH 访问）

用法：

    from runledger import Intent, ResourceSpec, SlurmJobManagerLedger

    intent = Intent(
        command="pw.x < pwscf.in > pwscf.out 2>&1",
        workdir="/nfs_hdd/2025/gaominliang/job123",
        expected_artifacts=[...],
    )

    resources = ResourceSpec(
        cpu=4,
        memory_gb=16,
        time_limit_min=120,
        partition="partCPU",
    )

    ledger = SlurmJobManagerLedger.connect_ssh(
        host="429pro",
        user="gaominliang",
    )

    result = ledger.submit(intent, resources)
"""

__version__ = "0.0.1"
__author__ = "gaominliang"

# 核心数据模型
from .models import (
    ArtifactValidationState,
    AttemptState,
    ResourceSpec,
    Artifact,
    Intent,
    Attempt,
    JobRecord,
    SubmissionResult,
    ReconciliationResult,
    SlurmConfig,
)

# 后端实现
from .backends import LocalBackend

__all__ = [
    "ArtifactValidationState",
    "AttemptState",
    "ResourceSpec",
    "Artifact",
    "Intent",
    "Attempt",
    "JobRecord",
    "SubmissionResult",
    "ReconciliationResult",
    "SlurmConfig",
    "LocalBackend",
]

"""Run Ledger：面向 Python 科学计算生态的轻量、可追溯 Slurm 作业生命周期账本。

核心仅用 Python 3.11+ 标准库，不耦合具体科学软件（VASP/QE/LAMMPS 等）。
推荐使用统一入口 :class:`runledger.RunService` 与 :class:`runledger.SubmissionPlan`。
"""

try:
    from importlib.metadata import version as _pkg_version
    __version__ = _pkg_version("run-ledger")
except Exception:
    __version__ = "0.1.0"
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
from .planning import SubmissionPlan
from .service import RunService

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
    "SubmissionPlan",
    "RunService",
]

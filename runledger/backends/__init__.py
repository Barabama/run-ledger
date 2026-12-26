"""
Run Ledger 后端支持

包含：
- LocalBackend: 本地 Slurm 访问
- SSHBackend: 通过 SSH 连接到远端 Slurm 集群
- FakeSlurmBackend: 用于测试（无需真实 Slurm）
"""

from .fake_slurm import FakeSlurmBackend
from .local import LocalBackend
from .ssh import SSHBackend

__all__ = ["LocalBackend", "SSHBackend", "FakeSlurmBackend"]

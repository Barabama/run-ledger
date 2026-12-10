"""
Run Ledger 异常

sbatch 的结果只有三种，必须区分：
- 成功：返回 job_id
- 明确拒绝：sbatch 进程正常退出且返回码 > 0，Slurm 没有接受作业
  → 抛出 SbatchRejected，attempt 记为 REJECTED，允许用户重试
- 结果未知：超时、被信号终止、SSH 中断、helper 响应无法解析等
  → 抛出 SbatchOutcomeUnknown，作业可能已被接受，
    attempt 记为 SUBMISSION_UNKNOWN，禁止自动重提，只能按 attempt token 对账
"""


class SbatchRejected(Exception):
    """Slurm 明确拒绝了提交（作业确定没有进入队列）。"""

    def __init__(self, message: str, returncode: "int | None" = None):
        super().__init__(message)
        self.message = message
        self.returncode = returncode


class SbatchOutcomeUnknown(Exception):
    """无法确定 Slurm 是否已接受作业（超时、SSH 中断、响应异常等）。"""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message

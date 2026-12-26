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


class RunLedgerError(RuntimeError):
    """领域层基础异常，携带稳定的机器可读 ``code``。"""

    def __init__(self, message: str, code: str = "error", next_action: str | None = None):
        super().__init__(message)
        self.message = message
        self.code = code
        self.next_action = next_action


class PlanError(RunLedgerError):
    """提交计划在产生副作用前校验失败（配置、目标冲突、目录/资源约束等）。"""

    def __init__(self, message: str, code: str = "invalid_plan"):
        super().__init__(message, code=code, next_action="修正提交规格或配置后重新预览")


class ApprovalError(RunLedgerError):
    """审批凭据不存在、过期、已消费且无法关联记录、或目标计划不匹配。

    除可安全重放已关联 attempt 的情况外，抛出此异常时绝不调用调度器。
    """

    def __init__(self, message: str, code: str = "approval_invalid"):
        super().__init__(message, code=code, next_action="重新运行预览获取新的 approval_digest")


class QueryFailedError(RunLedgerError):
    """调度器状态查询失败（不等于 0 匹配，也不改变已记录的作业事实）。"""

    def __init__(self, message: str):
        super().__init__(message, code="query_failed", next_action="检查网络或集群状态后重试查询；不要重投")

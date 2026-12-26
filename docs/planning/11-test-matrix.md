# 11 测试矩阵

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 分层策略

| 层次 | 工具 | 依赖真实 Slurm | 依赖真实 SSH |
|---|---|---|---|
| Unit | pytest | ✗ | ✗ |
| Transport mock | pytest + FakeTransport | ✗ | ✗ |
| Fake Slurm | pytest + fake_helper.py | ✗ | ✗ |
| Local integration | pytest（429pro 本地） | ✔ | ✗ |
| SSH integration | pytest（Windows → 429pro） | ✔ | ✔ |
| E2E | 手动/CI（提交真实 sleep 作业） | ✔ | ✔ |

大部分测试应在前三层完成；真实 Slurm 测试只用于最终验收和环境迁移验证。

## 1. 单元测试（Unit）

| # | 测试目标 | 断言 |
|---|---|---|
| U01 | ResourceSpec 序列化/反序列化 | 对称，等值 |
| U02 | intent_key 计算稳定 | 同 command+workdir+artifacts → 相同 key |
| U03 | 路径规范化：`posixpath.normpath` | /a/../b → /b；Windows 路径禁止传入 |
| U04 | resource_fingerprint 随 ntasks 变化 | ntasks 不同 → fingerprint 不同 |
| U05 | 资源变化不影响 intent_key | ntasks 变化 → intent_key 相同，resource_fingerprint 不同 |
| U06 | intent_salt 改变 intent_key | salt="v2" → 不同 key |
| U07 | attempt_token 唯一性 | 100 次生成不重复 |
| U08 | job.sh 生成不含 `--wrap` | shlex.join 对多词命令正确 |
| U09 | job.sh 中 receipt heredoc 边界为 quoted | `<<'RECEIPT'` 而非 `<<RECEIPT` |
| U10 | SubmissionResult.ok 属性 | state=SUBMITTED→True；REJECTION→False |
| U11 | lifecycle_state 派生规则（所有 12 种组合） | 参照 05 §4.2.1 表 |
| U12 | 无 ASE/pymatgen/atomate2/PySlurm 时能 `import runledger` | importlib 验证 |
| U13 | Artifact checker ABC 注册/查找 | register_checker + get_checker |
| U14 | SubmissionResult.error/warnings 字段默认 None/[] | dataclass 初值 |

## 2. 传输层 Mock 测试

| # | 测试目标 | 断言 |
|---|---|---|
| M01 | FakeTransport 返回 sbatch 成功 | attempt SUBMITTED，job_id 记录 |
| M02 | FakeTransport 返回 sbatch 超时 | attempt SUBMISSION_UNKNOWN |
| M03 | FakeTransport 返回 Slurm RUNNING | lifecycle RUNNING |
| M04 | FakeTransport 返回 Slurm NOT_FOUND + exited receipt | lifecycle FINISHED_UNVERIFIED |
| M05 | FakeTransport 返回 NOT_FOUND 且无 receipt | lifecycle LOST |
| M06 | SSH 退出码 255 | TransportError |
| M07 | JSON 格式错误响应 | ProtocolError，不影响 Ledger |
| M08 | 版本 major 不匹配 | VERSION_MISMATCH，提示升级 |

## 3. Fake Slurm 测试（fake_helper.py）

| # | 场景 | 断言 |
|---|---|---|
| F01 | 相同 intent 重复提交（PENDING） | 返回 existing=True，同一 job_id |
| F02 | COMPLETED+VALID 重复提交 | 返回 existing=True，不新建 attempt |
| F03 | FAILED 后重提交（force=False） | REJECTED_DUPLICATE（policy 阻止） |
| F04 | FAILED 后 force=True + reason | 新建 attempt，旧 attempt 保留 |
| F05 | 并发 2 个相同 intent 提交 | 仅一个 SUBMITTED，另一返回 existing |
| F06 | SUBMISSION_UNKNOWN → reconcile → 1 match | 状态更新为 SUBMITTED |
| F07 | SUBMISSION_UNKNOWN → reconcile → 0 match | stays SUBMISSION_UNKNOWN，不自动 resolve |
| F08 | SUBMISSION_UNKNOWN → reconcile → >1 match | AMBIGUOUS，要求人工 resolve |
| F09 | cancel RUNNING → Slurm CANCELLED | lifecycle FAILED（CANCELLED） |
| F10 | COMPLETED 但 artifact missing | lifecycle ARTIFACT_INVALID / MISSING |
| F11 | COMPLETED + artifact VALID | lifecycle SUCCEEDED |
| F12 | resolve as not-submitted with reason | state=NOT_SUBMITTED，写 audit_log |
| F13 | QUEUED/RUNNING 时 force=True 拒绝 | REJECTED_FORCE（不允许） |
| F14 | attempt_token 在 reconcile squeue 中被找到 | exactly-1 → adopt job_id |

## 4. 传输集成测试（Local，仅 429pro）

| # | 场景 |
|---|---|
| L01 | LocalTransport 调用 fake_helper.py（无需真实 sbatch） |
| L02 | 429pro 上真实 `squeue --noheader --format='%i\|%T\|%k'` 返回结构正确 |
| L03 | 真实 sbatch sleep 1（需人工批准） |
| L04 | sbatch 成功 → job_id 解析 |
| L05 | 429pro 本地 SQLite 创建与读写 |

## 5. SSH 集成测试（Windows → 429pro）

| # | 场景 |
|---|---|
| S01 | ssh hpc429 python3 --version ≥3.9（前提）|
| S02 | NDJSON ping/pong round-trip（< 5s） |
| S03 | Windows Client → SSH → submit_intent（fake_helper） |
| S04 | SSH 连接中断（server kill）→ TransportError，Ledger SUBMISSION_UNKNOWN |
| S05 | 多 Client 并发 submit 同一 intent → exactly-1 SUBMITTED（BEGIN IMMEDIATE） |

## 6. 回归测试（ht-vasp compat 层）

| # | 场景 |
|---|---|
| R01 | SlurmJobManager().get_cpu_config() → SlurmConfig（ntasks≥1） |
| R02 | submit_command(cmd, config, conda_env, workdir) → job_id string 或 None |
| R03 | get_job_status(job_id) → "RUNNING"/"PENDING"/"COMPLETED"/"FAILED"/"NOT_FOUND" |
| R04 | is_job_completed(job_id) → True/False（NOT_FOUND→False，不再返回 True） |
| R05 | cancel_job(job_id) → no exception |
| R06 | compat 层无任何顶层 import 触碰 pymatgen/ASE/atomate2 |

## 7. 验收场景（人工执行，记录结果）

| # | 场景 |
|---|---|
| A01 | nodelist=None CPU 任务提交成功 |
| A02 | nodelist="429e" 点名节点提交成功 |
| A03 | partGPU 任务提交（先确认账号 GPU 权限） |
| A04 | 完整 E2E：submit → RUNNING → COMPLETED → validate VALID |
| A05 | 完整 E2E：submit → FAILED → 报告 exit_code |
| A06 | SUBMISSION_UNKNOWN → reconcile → 恢复 job_id |
| A07 | rl-skill 流程：Agent 通过 MCP preview + 用户确认 + submit |

## 8. 专项测试

| # | 场景 |
|---|---|
| SP01 | Ledger 文件权限 0600（ls -l 验证） |
| SP02 | audit_log 写入一行（resolve 操作后检查） |
| SP03 | 无 Docker / 无 sacct 时工具正常降级 |
| SP04 | approval_digest 重放（使用两次）→ APPROVAL_INVALID |
| SP05 | approval_digest TTL 过期 → APPROVAL_INVALID |
| SP06 | rl-skill.md 随包安装后路径可访问（`python -m runledger.skills`） |

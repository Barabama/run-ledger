# 02 现有 ht-vasp Slurm 代码审查

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

## 0. 审查对象与来源（2026-12-07 更新）

| 来源 | 位置 | 版本 | manager.py | 有 Ledger/Intent？ |
|---|---|---|---|---|
| A. 本机 `master` | `D:/Documents/Projects/ht-vasp`；当前跟踪 `github/master`，Gitee 仍为 remote `origin` | `6002f2a` | 574 行 | **有**（见下） |
| B. Gitee `origin/master` | 同一 clone 的 remote-tracking ref | `4822c83`；比 GitHub master 少 118 commits | 315 行 | **没有** Ledger / Intent / Reconciliation |
| C. GitHub `feat-dfpt-qha` | 本地 tracking branch `github/feat-dfpt-qha` | `c2c968a` | 574 行 | 与 GitHub master 使用相同 Slurm manager |
| D. GitHub `feat-tb2j-sqs` | 本地 tracking branch `github/feat-tb2j-sqs` | `0786b7c` | 574 行 | 与 GitHub master 使用相同 Slurm manager；增加工作流入口测试 |

- Git 图证实 Gitee 与 GitHub 具有共同祖先 `4822c83`；GitHub master 相对 Gitee `origin/master` 前进 118 commits。此前仅看 Gitee checkout 得到的“无 Ledger”结论只适用于旧版本。
- `feat-dfpt-qha` 与 GitHub master 的 Slurm manager 相同；`feat-tb2j-sqs` 相对该分支也没有 manager 差异。两分支均已在本地建立远端跟踪，工作树 clean。
- GitHub master 与新分支都在 `htvasp/slurm/manager.py` 中实现 Ledger、`submit_intent`、`get_job_state`、`reconcile_ledger` 等接口；没有独立 `ledger.py` / `models.py`。GitHub master 还包含 `tests/test_slurm_idempotency.py` 和 `tests/test_slurm_entrypoints.py`，测试使用 monkeypatch/fake，不提交真实作业。

## 1. 文件级结构

```
htvasp/slurm/__init__.py   # Gitee origin/master: 旧导出；GitHub master: 导出 Ledger/marker 相关符号
htvasp/slurm/manager.py    # Gitee origin/master: 315 行；GitHub master/特性分支: 574 行
```
GitHub manager 仅用标准库：hashlib json logging os shlex subprocess tempfile time uuid contextlib dataclasses pathlib typing；`fcntl` 在 `file_lock` 内局部导入。无 atomate2/pymatgen/jobflow import，但 `SlurmConfig` 和 marker 仍含 VASP/HT-VASP 命名及默认值。

## 2. 实现逐项（GitHub master/特性分支，行号为当前 574 行版本）

| 功能 | 位置 | 评价 |
|---|---|---|
| 常量 | :20-26 LEDGER_SCHEMA_VERSION=1，LEDGER_KIND="htvasp.slurm_intent_ledger"，INTENT_STATES={planned,submitting,submitted,active,completed,failed,reconcile_required} | Slurm 状态与意图状态混在一个字段；无 artifact 状态 |
| `payload_fingerprint` | :29 | sha256(JSON sort_keys，紧凑，`default=str`)。`default=str` 会让不可序列化对象（如含内存地址的 repr）以 str 入哈希，**可能不稳定** |
| `new_run_id/stable_run_id` | :34/:38 | 含时间戳的 run_id 是动态字段；若进入 intent_key 则破坏幂等（取决于调用方是否传 run_id） |
| `atomic_json_write` | :44 | tmp+fsync+`os.replace`+目录 fsync，写本身原子 ✔；`os.O_DIRECTORY` 在 Windows 不存在（已 try/except） |
| `file_lock` | :72 | `fcntl.flock(LOCK_EX|LOCK_NB)`，轮询 50ms，timeout=60s；**POSIX-only**，Windows 上 `import fcntl` 即失败；NFS 上 flock 语义 UNKNOWN |
| `SubmissionResult` | :94 | (intent_key,state,job_id,existing,submitted,reconcile_required)，`.ok` |
| artifact marker | :107-180 | `write_completion_marker(...)`、`artifact_marker_matches` 比较 intent_key/system_name/stage/recipe_version/settings_fingerprint/manifest_fingerprint；**只证明"这个目录是为该 intent 写的"，不含科学验收、hash、checker 版本、报告** |
| `SlurmConfig` | :181 | 增加 dependency、conda_env、module_name；仍含 vasp_cmd/vasp_gam_cmd |
| `intent_key(...)` | :224 | 对 command_fingerprint + config_fingerprint 等取哈希 → **资源变化即新 key**，且入参含 `run_id`/`retry_attempt` |
| ledger 读写 | :241-290 | `_ledger_payload` 兼容旧 list 型 ledger（旧条目 → reconcile_required）；整文件 JSON 重写 |
| 状态查询 | :291-316 | squeue `--format=%T`；失败再 sacct（429 无 accounting，sacct 必失败） |
| `find_jobs_by_intent` | :317 | squeue `%i|%T|%k` 与 sacct `--starttime=1970-01-01` 按 comment `htvasp-intent:{key}` 匹配 |
| `reconcile_entry/reconcile_ledger` | :344/:373 | 见 §4 |
| `submit_intent` | :392 | 见 §4 |
| `submit_command` | :482-522 | 参数数组调用 `subprocess.run`，没有 Python `shell=True`；仍以 `--wrap={full_command}` 交给 Slurm shell；`--comment=htvasp-intent:{key}`；env `HTVASP_INTENT_KEY`；无 timeout、无 `--parsable` |

Gitee `origin/master` 旧 manager 的差异：曾使用 `shell=True` 和 `--wrap`、异常路径有未绑定 `result` 风险、把查无作业视为完成，且无 Ledger。GitHub manager 已使用参数数组、查无状态返回 `False`，并加入 Ledger/reconcile；但 `--wrap` 和失败分类风险仍存在。

## 3. 通用 vs 专属

- **结构上可复用约 30–40%（粗略估计，不是代码复制比例）**：Slurm 资源字段、命令参数映射、状态归一化和 fingerprint 基础；需先去掉 VASP/集群默认值并重做生命周期核心。
- **必须抽象**：`vasp_cmd/vasp_gam_cmd`（移到 VASP 适配器/兼容层）；`partition: Literal["partCPU","partGPU"]`（改为 ClusterProfile 校验）；`init_module` 的 `. /etc/profile.d/modules.sh`、`init_conda` 的 `/opt/miniconda3/...`、`Path.cwd()` 相对路径解析（进 ClusterProfile）；默认 job_name "vasp-*"、默认 ntasks/memory；marker 字段 system_name/stage/recipe_version（改为通用 `labels` + 适配器 namespace）。
- **VASP 耦合点（浅）**：字段名与默认值，无 import 级耦合。
- **集群耦合**：partCPU/partGPU、module 初始化路径（429pro 上 `/usr/share/modules/init/bash` 与 `/etc/profile.d/modules.sh` 均存在，已核实）、miniconda 路径。

## 4. Ledger / 并发 / 恢复评估（任务书 §3 的 10 项）

1. **通用部分**：见 §3。
2. **htvasp/VASP 命名残留**：`htvasp.slurm_intent_ledger`、comment 前缀 `htvasp-intent:`、env `HTVASP_INTENT_KEY`、`vasp_*` 字段、默认 job_name。
3. **VASP 默认参数**：GitHub 版本的默认 CPU 配置 `ntasks=48`、`memory="96G"`；Gitee 旧版本的 `get_cpu_config` 默认 `ntasks=48`、`memory="20G"`。
4. **模块初始化路径**：两个版本均用 `/etc/profile.d/modules.sh`；任务书用 `/usr/share/modules/init/bash`；两者在 429pro 均存在。
5. **直接抽取 / 需重构**：见 §3。
6. **JSON ledger + 锁能否并发**：同一台 POSIX 机器、同一本地文件系统上，多进程 `flock` 在"读-改-写"期间串行化可行。但：(a) Windows 不可用；(b) NFS 上 flock 语义 UNKNOWN（429 的 /nfs_hdd 在 429pro 上是本机 ext4，429e 是否网络挂载 UNKNOWN）；(c) 整文件重写随 ledger 增大变慢；(d) 锁在 `submit_command` 期间一直持有，sbatch 慢时全局阻塞、超 60s 触发 TimeoutError；(e) 无查询能力。
7. **SSH 中断后能否恢复**：部分。GitHub manager 在 sbatch 前把 `submitting` 落盘；异常或成功但无法解析 job ID 时，返回 `reconcile_required`，之后 `find_jobs_by_intent` 按 comment 找回。缺口：
   - `submit_command` 对 `OSError`/`CalledProcessError` 返回 `None` → `submit_intent` 把 falsy job_id 记为 **failed**（"拒绝"与"未知"混淆），可能掩盖已被接受的作业；
   - sacct 兜底在 429 **完全无效**（accounting disabled）；squeue 只在作业存活（及结束后约 MinJobAge=300s）时有效；
   - `--comment` 在 429 的 squeue `%k` 是否保留 **UNKNOWN**（需 canary）；
   - 恢复只在"恰好 1 个匹配"时采纳，0 个或多个均 reconcile_required——这点保守，是对的。
8. **Artifact marker 语义**：仅身份字段匹配 + 文件存在，不含完整性/hash/checker/验收报告 → 不满足任务书 C。
9. **向后兼容**：见 §5。
10. **测试覆盖**：GitHub master 含 Slurm 幂等/并发/reconcile/重试/marker mock 测试，以及工作流调用入口测试；SQS 分支增加新入口和 SCDM/basis 参数传递测试。Windows 本机执行 `python -B -m pytest -p no:cacheprovider tests/test_slurm_idempotency.py tests/test_slurm_entrypoints.py -q` 得到 **14 failed, 3 passed**：Ledger 测试因 `fcntl` 不可用失败；调用入口测试因当前环境缺少 `pymatgen` 失败。未提交真实作业。测试本身不证明 429 的 sacct-disabled/MinJobAge 行为。

## 5. 调用方清单（Gitee 旧版及 GitHub 当前版，兼容目标）

`main_oj.py:133`（submit_jobs，ntasks=32）、`main_mag.py:133`、`main_qha.py:140`、`conioh_nscf.py:141`、`tests/test_{nscf:259, oj:409, qha:221, relax:178, static:191}.py`、`tries/try_oj.py:404-422,690`、`tries/try_sqsgen.py:53`。共同模式：

```python
manager = SlurmJobManager()
config = manager.get_cpu_config(job_name=..., output_log=..., ntasks=..., memory=...)
job_id = manager.submit_command(command=..., config=config, conda_env="htvasp", workdir=".")
if not job_id: log.error(...)
```
兼容层必须保持：`get_cpu_config` 的 kwargs、`submit_command` 返回 `str | None`，并明确处理调用方同时存在的 `work_dir` 与旧脚本中的 `workdir` 拼写。GitHub 当前 manager 只声明 `work_dir`；`gap_scan.py`、`conv_test.py`、`tries/try_sqsgen.py` 等仍传 `workdir`，这是迁移回归风险，不能假定旧 API 已兼容。

## 6. 现存不足

提交结果三态缺失；锁仅 POSIX 且持锁时间长；JSON 全量重写；缺 `--parsable`、作业脚本、数组、通用 GRES/account/qos/export；无 sbatch 超时；marker 非科学验收；资源参与 intent_key；`default=str` 哈希稳定性；尚未验证 429 集群 comment 可见性；Gitee/GitHub 的提交祖先关系已核实。

## 7. 兼容性风险

- R1 新核心若改变 `submit_command` 返回/异常语义，所有脚本静默变化 → 兼容层保留 `None` 返回，内部走新生命周期，UNKNOWN 通过日志与属性暴露；同时对 `work_dir`/`workdir` 做显式适配。
- R2 B 的旧 ledger 格式（kind=`htvasp.slurm_intent_ledger`, schema 1, 兼容旧 list）若有真实样本需只读导入；**目前未见真实 ledger 样本**。
- R3 ht-vasp 依赖钉死 atomate2/pymatgen 版本，Run Ledger 不得反向依赖。

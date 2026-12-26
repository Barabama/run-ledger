# RunLedger v0.1.0 Canary 推广与配置发布记录

本文记录 RunLedger v0.1.0 面向本机四个真实 Slurm 集群的全局配置、Magpie MCP 全局共享发布状态、scnet RSA 私钥配置步骤与真实 Canary 验证口径。

安全边界：**未经用户明确授权，严禁连接真实集群、提交或取消真实作业**。离线验证命令保持为 `python -m pytest --ignore=tests/test_canary.py -m 'not integration and not canary' -ra`。本文不含任何私钥内容或密码。

## 1. 配置与 Magpie 全局发布状态

### 1.1 全局集群配置 `~/.runledger/credentials.toml`

配置文件位置：`C:\Users\bar\.runledger\credentials.toml`（即 `~/.runledger/credentials.toml`，Linux 上为 `~/.runledger/credentials.toml`）。所有 Agent、所有工作目录共用这一份配置，默认 `default = "429pro"`。四个 profile 统一 `mode = "ssh"`、`strict_host_key = true`：远端**无需安装 `runledger` 包**，首次使用时自动在远端 `~/.cache/runledger/` 下原子缓存零依赖 agent（`rl_agent_<sha16>.py`）与解释器选择包装脚本（`run_agent_<sha16>.sh`）。

| profile | host:port | user | identity_file | Slurm / 分区 | accounting (`sacct`) | 共享存储 vs 节点本地盘 |
|---|---|---|---|---|---|---|
| `429pro`（默认） | `10.144.144.1:22` | `mcmf429` | 未指定（默认密钥/agent） | Slurm 23.11.4；`partCPU`（默认）、`partGPU`（V100） | **不可用**（`accounting_storage is disabled`），`MinJobAge` 短 | **共享盘 `/nfs_hdd`**；`/home` 是登录节点本地盘（跨计算节点不共享） |
| `B5070` | `10.144.144.11:22` | `mcmf507` | 未指定 | Slurm 23.11.4；`partCPU`、`partGPU`（P100） | **不可用** | **共享盘 `/nfs_ssd`**（自 B5071 NFS 挂载）与 `/workspace`；`/home` 为登录节点本地盘 |
| `scnet` | `cancon.hpccube.com:65023` | 按本机配置（示例 `acyf6qtodo`） | 本机为 `C:/Users/bar/.ssh/id_rsa_scnet`；其他机器写各自路径如 `~/.ssh/id_rsa_scnet` | Slurm 24.05（`/opt/gridview/slurm/bin`）；`Agent2`（`Default=NO` **无默认分区**，必须显式 `--partition=Agent2`） | **可用** | `$HOME`（`/public/home/...`）跨登录节点与计算节点共享；多登录节点（login01/03/04/07…）轮询，`/tmp` 不跨登录节点共享；部分登录节点默认 Python 3.6.8，部分只有 `/usr/local/bin/python3`（3.8.5）或 module `python/3.8.10` |
| `fznet`（锋至科技） | `10.5.10.4:22` | `hy_fzu_wubo` | 未指定 | Slurm 22.05.8；`b8168`、`c7542`、`b7542`、`d8168` 等，**账号与分区严格绑定**（如 `account=brsc, partition=c7542` 或账号 `hy_fzu_wubo` 自身授权组合；`--account=brsc --partition=b8168` 会被拒 `Invalid account or account/partition combination specified`） | 以 `doctor` / `_sacct_available` 实测为准 | `$HOME=/public1/home/hy_fzu_wubo` 共享；远端 Python 3.9.13；共享超算排队时间可能较长 |

### 1.2 Magpie `runledger-gml` 当前发布状态

按用户要求，MCP server 已暴露给本机 Magpie 支持 user-wide MCP 配置的**全部 7 个 Agent 客户端**（修改通过官方 `magpie library mcp` CLI 完成，非手改 JSON）：

- **MCP 名称**：`runledger-gml`；`SERVER_NAME = "run-ledger"`，`SERVER_VERSION` 取包版本 `runledger.__version__`（本轮异源审查整改后迭代为 **`0.1.2`**）。
- **启动命令**：`C:\ProgramData\miniconda3\python.exe -B -P -m runledger.mcp --allow-write submit,cancel,reconcile`（暴露默认 6 个只读/预览工具 + `rl_submit`、`rl_cancel`、`rl_reconcile` 共 **9 个工具**）。
- **环境变量**：
  - `RUNLEDGER_CONFIG_FILE = C:\Users\bar\.runledger\credentials.toml`
  - `DO_NOT_TRACK = "1"`
  - **已去掉 `PYTHONPATH`**：代码通过标准 `pip install --no-deps -e D:\Documents\Projects\RunLedger`（可编辑安装）安装到本机 Python 环境，包元数据与源码 `__version__` 保持同步，不依赖裸 `PYTHONPATH`；同时已移除旧的单项目专用 `RUNLEDGER_CONFIG_DIR` 与废弃的 `RUNLEDGER_MCP_SSH_HOST` / `RUNLEDGER_MCP_SSH_USER`。
- **暴露范围**：Magpie Library `agents = [claude, codex, copilot, dsh, opencode, trae-cn, zed]`，已执行 `magpie library sync` 同步到各 Agent 配置文件，所有配置文件中均已清除 `delivery_submit`。
- **直连路由**：已执行 `magpie library mcp router runledger-gml direct`（`hub: "direct"`），使 Codex 等客户端**直接以 stdio 启动新命令**，绕开 Magpie 常驻 GUI 进程缓存的旧 router 命令快照（旧缓存中仍是废弃的 `--allow-write delivery_submit`）。
- **写能力安全保证**：`rl_submit` 与 `rl_cancel` 在 MCP 服务端强制 `enforce_approval=True`，只接受 `rl_preview_submit` / `rl_preview_cancel` 返回的 `approval_digest`（绑定目标 `target_key` 与计划快照，预览后不可篡改；默认 24 小时过期；SQLite `approval_grants` 原子一次消费，重放幂等返回原 attempt 不重复提交）；`rl_reconcile` 只融合队列/回执/`sacct` 证据并写回账本，绝不调用 `sbatch`。
- **回滚方式**：如需回滚 Magpie MCP 配置，可从 Magpie 备份目录/配置快照 **`before-runledger-v010-mcp`** 恢复对应 Agent 的 MCP 配置项；或通过 `magpie library mcp` CLI 将 `runledger-gml` 的参数/env 改回旧值、视需要执行 `magpie library mcp router runledger-gml hub`（恢复经 Magpie hub 路由）并再次运行 `magpie library sync` 分发到各客户端。回滚后同样需重启对应 Agent 会话生效。

> **生效时机（重要）**：配置文件中虽已清除 `delivery_submit` 并指向新命令，但**已经处于运行中的 Agent 会话**（其进程内已加载会话启动时的旧 MCP 工具定义、或仍持有旧的 stdio 连接）**必须重启该 Agent 会话后**才会加载新工具列表和配置。例如 Codex 在配置更新后启动新会话会立即看到 9 个工具；未重启的旧 Codex 会话仍保留启动时缓存的旧工具定义。

## 2. scnet RSA 私钥配置指南（面向用户操作说明）

scnet 从平台下载的密钥文件通常是一个 `.txt` 文本文件（如 `xxx.txt`），内容是 OpenSSH RSA 私钥，**平台密钥有效期至 2027-03-26**。到期前请登录 scnet 平台续期/重新下载密钥并替换本地文件。请勿把私钥内容打印到聊天窗口、写入 TOML 或提交进 git。

### 2.1 保存私钥到 `~/.ssh/id_rsa_scnet`

1. 将平台下载的 `.txt` 文件内容**原样**保存为无扩展名文件 `%USERPROFILE%\.ssh\id_rsa_scnet`（PowerShell 路径 `$env:USERPROFILE\.ssh\id_rsa_scnet`）：
   - 保留完整头尾标记：`-----BEGIN RSA PRIVATE KEY-----` 开头、`-----END RSA PRIVATE KEY-----` 结尾；
   - 换行符保持 **LF**（不要混入多余空行或 BOM；PEM 内容均为 ASCII 字符，若用 PowerShell 写入，可用 `[IO.File]::WriteAllText("$env:USERPROFILE\.ssh\id_rsa_scnet", (Get-Content -Raw $txtPath).Trim() + "`n", [System.Text.Encoding]::ASCII)` 显式以无 BOM ASCII 写入）；
   - 若目录不存在先执行 `New-Item -ItemType Directory -Force "$env:USERPROFILE\.ssh"`。
2. 不要把私钥文件命名为 `id_rsa_scnet.txt`（带 `.txt` 扩展名容易配错路径，且 OpenSSH 对权限检查同样适用）。

### 2.2 Windows `icacls` 收紧权限

OpenSSH 要求私钥仅当前用户可读。在 **PowerShell** 中执行：

```powershell
icacls "$env:USERPROFILE\.ssh\id_rsa_scnet" /inheritance:r
icacls "$env:USERPROFILE\.ssh\id_rsa_scnet" /grant:r "$env:USERNAME:(R)"
icacls "$env:USERPROFILE\.ssh\id_rsa_scnet"
```

第一条命令移除继承权限（避免 Administrators/Users 组残留读取权限），第二条只授予当前用户只读权限 `(R)`；最后一条用于核对 ACL 列表。

### 2.3 `known_hosts` 主机公钥指纹核验（保持 `StrictHostKeyChecking=yes`）

不要通过关闭 `StrictHostKeyChecking`（设为 `false` 或 `no`）来绕过主机身份核验。应把 scnet 登录节点的主机公钥写入 `~/.ssh/known_hosts`，并核对平台公布的指纹：

```powershell
# 将 65023 端口的主机公钥追加到 known_hosts（首次写入前建议先与平台公布的指纹核对）
ssh-keyscan -p 65023 cancon.hpccube.com >> "$env:USERPROFILE\.ssh\known_hosts"

# 核对 known_hosts 中各条目指纹（SHA256），与 scnet 官方公布指纹比对
ssh-keygen -lf "$env:USERPROFILE\.ssh\known_hosts"
```

保持配置 `strict_host_key = true`（对应 `ssh -o StrictHostKeyChecking=yes`）。当前本机已完成密钥保存、ACL 收紧与 `known_hosts` 指纹配置。

### 2.4 `credentials.toml` 配置块

通用写法（其他机器按自己的私钥路径填写，`identity_file` 支持 `~` 展开）：

```toml
[clusters.scnet]
host = "cancon.hpccube.com"
port = 65023
user = "your_scnet_username"
identity_file = "~/.ssh/id_rsa_scnet"
mode = "ssh"
strict_host_key = true
```

本机当前 `[clusters.scnet]` 的 `identity_file` 配置为 `"~/.ssh/id_rsa_scnet"`（由 RunLedger 自动展开为 `C:\Users\bar\.ssh\id_rsa_scnet`）。配置了 `identity_file` 后，RunLedger 所有 SSH 调用自动附带 `-o IdentitiesOnly=yes`，避免 agent 中多把密钥导致 `Too many authentication failures`。

> **安全警告**：私钥文件属于敏感凭据，严禁执行 `git add` 提交到仓库，严禁通过 IM/邮件明文转发，也严禁让 Agent 读取或打印私钥正文。

## 3. 四个集群的 Canary 目标说明与运行命令

### 3.1 测试文件与门禁隔离关系

| 测试文件 | 测试函数数 | marker 声明目标 | 门禁与隔离说明 |
|---|---|---|---|
| `tests/test_canary.py` | **5 个**（E01–E06 合并为 5 个测试函数，保持 `tests/test_canary_gating.py` 的 12 项门禁计数不变） | 主要为 `429pro`、部分含 `B5070`/`429e` | 兼容 `ssh` 直连模式（使用配置的 `host`/`port`/`identity_file`/`strict_host_key`），远端只在隔离目录 `$HOME/runledger-canary`（或 `RUNLEDGER_CANARY_WORKDIR_ROOT`）下运行并清理 |
| `tests/test_canary_v010.py` | **4 个**（每集群一个独立函数） | 分别带 `@pytest.mark.canary("429pro")`、`("B5070")`、`("scnet")`、`("fznet")` | 受 `tests/conftest.py` 的 `--canary` + `--canary-target <profile>` 双重门控：默认全部 `skip`，绝不发起 SSH；离线命令 `python -m pytest --ignore=tests/test_canary.py -m 'not integration and not canary' -ra` 通过 `-m` 把这 4 个 `canary` 用例 deselect（加 `--ignore` 只是额外保险） |

`tests/test_canary_v010.py` 的运行与隔离机制：

- **本地隔离**：把全局 `credentials.toml` 复制到 pytest `tmp_path/cfg/credentials.toml`，并用 `RUNLEDGER_CONFIG_DIR` / `RUNLEDGER_STATE_DIR` 指向 `tmp_path` 下目录，**不读写用户真实账本**（`tmp_path` 由 pytest 自动回收）。
- **远端隔离目录**：在 `<workdir_root>/rl-canary-<uuid>` 下运行。`workdir_root` 默认 `$HOME/runledger-canary`，推荐用环境变量显式指向共享盘根目录：
  - `RUNLEDGER_CANARY_WORKDIR_429PRO`：例如 `/nfs_hdd/2025/gaominliang/runledger-canary`
  - `RUNLEDGER_CANARY_WORKDIR_B5070`：例如 `/nfs_ssd/runledger-canary`
  - `scnet` / `fznet` 的 `$HOME` 本身共享，也可设置 `RUNLEDGER_CANARY_WORKDIR_SCNET` / `RUNLEDGER_CANARY_WORKDIR_FZNET` 覆盖。
  - 变量名生成规则为 `RUNLEDGER_CANARY_WORKDIR_` + profile 名转大写（非字母数字替换为 `_`）。
- **分区、账号与额外 sbatch 参数**：`RUNLEDGER_CANARY_PARTITION_<PROFILE大写>` 覆盖默认分区（默认 `scnet=Agent2`、`fznet=c7542`、其余 `partCPU`）；`RUNLEDGER_CANARY_ACCOUNT_<PROFILE大写>` 可显式指定 Slurm `--account`（同时作用于裸 SSH 对照作业与 RunLedger `spec_dict["resources"]["account"]`）；`RUNLEDGER_CANARY_SBATCH_EXTRA` 提供额外 `sbatch` 参数（注意：该变量只拼入裸 SSH 对照作业的 `sbatch` 命令，不进入 `spec_dict`/`preview_submit`）。实测 `fznet` 未显式传 `--account`（使用用户默认关联账户）在 `c7542` 上即可成功提交并完成。
- **生命周期验证**：
  1. `doctor` 分层自检；
  2. 裸 SSH `sbatch` 提交一个对照 sleep 作业，用 `svc.status(job_id)` 验证如实返回 `tracked_in_local_ledger=False` 且 `state` 不是 `not_submitted`；
  3. `svc.preview_submit(..., spec_dict=...)` 预览并生成 `approval_digest`，随后 `svc.submit(approval_digest=...)` 提交；
  4. 用同一 `approval_digest` 重放 `submit`，断言 `job_id`/`attempt_id` 不变且 `warnings` 含 `replayed_approval_digest`（不重复调用 `sbatch`）；
  5. `reconcile` 观察窗（30 次 × 3 秒 ≈ 90 秒）：
     - 若拿到退出回执/完成证据：调用 `svc.validate` 必须返回 `state == "succeeded"` 且 `artifact_state == "VALID"`（真实产物 `canary_result.txt` 验收通过）；
     - 若观察窗内仍在排队（如共享超算繁忙）：**不强判成功**，改走 `preview_cancel` + `cancel(approval_digest)` 取消闭环，并调用 `status` 核验 `live_slurm.slurm_state` 为 `CANCELLED`/`COMPLETING` 或已离开实时队列；
  6. 对裸 SSH 对照作业执行 `preview_cancel` + `cancel`；`finally` 块无条件对本次所有 `job_id` 执行 `scancel`，并仅删除以 `resolved_root/rl-canary-` 为前缀的本次隔离目录，绝不动其他目录。

### 3.2 运行命令（必须先获得用户明确授权）

以下命令都会连接真实集群并提交测试作业，**只在用户明确批准后运行**。

PowerShell 示例（也可换成 bash 的 `export VAR=...`）：

```powershell
# 1) 指定共享盘 Canary 根目录（强烈建议 429pro / B5070 显式设置，避开非共享 /home）
$env:RUNLEDGER_CANARY_WORKDIR_429PRO = "/nfs_hdd/2025/gaominliang/runledger-canary"
$env:RUNLEDGER_CANARY_WORKDIR_B5070  = "/nfs_ssd/runledger-canary"

# 2) 单独跑某一个 profile
python -m pytest tests/test_canary_v010.py --canary --canary-target 429pro -v
python -m pytest tests/test_canary_v010.py --canary --canary-target B5070 -v
python -m pytest tests/test_canary_v010.py --canary --canary-target scnet -v
python -m pytest tests/test_canary_v010.py --canary --canary-target fznet -v

# 3) 一次跑四个 profile
python -m pytest tests/test_canary_v010.py --canary --canary-target 429pro --canary-target B5070 --canary-target scnet --canary-target fznet -v

# 4) 原有 E01–E06 Canary（如同时授权 429pro 与 B5070）
python -m pytest tests/test_canary.py --canary --canary-target 429pro --canary-target B5070 -v
```

不授权任何真实 Canary 时的离线回归命令（保持唯一标准，不要运行裸 `pytest`）：

```bash
python -m pytest --ignore=tests/test_canary.py -m 'not integration and not canary' -ra
```

## 4. 实测 Canary 结果记录

测试日期：**2026-12-26**（用户已明确授权在隔离目录下对 `429pro`、`B5070`、`scnet`、`10.5.10.4` 做 Canary 验证；`10.5.10.4` 随后按用户要求命名为 `fznet`（锋至科技）并以其重新跑通全流程）。四台集群的测试作业均为临时 `echo` 小作业，隔离目录与测试 `job_id` 在 `finally` 中无条件清理，**四台集群复核 `squeue -u $USER` 均为空，无残留测试作业和隔离目录**。

| 集群 | 运行命令 | 结果（passed/skipped/failed 明细） | 全闭环产物验收 or 排队取消闭环 | 发现的问题与回流修复 | 遗留注意事项 |
|---|---|---|---|---|---|
| `429pro` | `pytest tests/test_canary_v010.py --canary --canary-target 429pro`（`RUNLEDGER_CANARY_WORKDIR_429PRO=/nfs_hdd/2025/gaominliang/runledger-canary`） | **1 passed**（`test_canary_v010_429pro`；最终轮 4 集群合计 **4 passed in 207.96s**） | **全闭环产物验收通过**：最终轮 job_id `74450`（前一轮 `74447`），`validate` 得 `state="succeeded"`、`artifact_state="VALID"`；同 digest 重放未产生新提交；裸 SSH 对照作业 `tracked_in_local_ledger=False` 且 `state != not_submitted` | 证实无 `sacct` 环境下远端共享盘退出回执（receipt）可靠支撑终态与退出码判定；暴露并修复登录节点本地盘 `/home` 非共享导致回执不可见的问题（见第 5 节） | 日常 `workdir` 必须放 `/nfs_hdd` 等共享盘，建议 profile 设 `allowed_workdir_root="/nfs_hdd"` |
| `B5070` | 同上（`--canary-target B5070`，`RUNLEDGER_CANARY_WORKDIR_B5070=/nfs_ssd/runledger-canary`） | **1 passed**（`test_canary_v010_B5070`） | **全闭环产物验收通过**：最终轮 job_id `2652`（前一轮 `2650`），`validate` 得 `state="succeeded"`、`artifact_state="VALID"`；digest 重放幂等、裸 SSH 对照可见性全部通过 | 同 `429pro`，验证 `/nfs_ssd` 共享盘回执路径完整可靠 | 日常 `workdir` 放 `/nfs_ssd` 或 `/workspace`（`/home` 不跨计算节点共享） |
| `scnet` | 同上（`--canary-target scnet`，默认分区 `Agent2`，未设共享盘根变量直接用 `$HOME`） | **1 passed**（`test_canary_v010_scnet`） | **全闭环产物验收通过**：最终轮 job_id `132864639`（前一轮 `132863189`），`validate` 得 `state="succeeded"`、`artifact_state="VALID"` | 暴露并回流 4 项通用修复：① 远端 agent 兼容 Python 3.6（剥离 `future annotations`/类型注解、`_run_cmd` 去 `capture_output`/`text`）；② 多登录节点 Python 环境不一致 → 远端 `run_agent_<sha>.sh` 解释器选择包装脚本；③ 非默认分区/无默认分区集群要求显式 `resources.partition` 真正写入脚本指令；④ `identity_file` 展开 `~` 并加 `IdentitiesOnly=yes` | 私钥有效期至 **2027-03-26**，到期前需在平台续期 |
| `fznet`（原 `10.5.10.4`） | 同上（`--canary-target fznet`，默认分区 `c7542`、默认账户关联） | **1 passed**（`test_canary_v010_fznet`） | **全闭环产物验收通过**：最终轮 job_id `315474`（前一轮 `315456`），`validate` 得 `state="succeeded"`、`artifact_state="VALID"`（连续两轮均在观察窗内完成，未走取消降级分支） | 按用户要求将 profile 从 IP 字面名 `10.5.10.4` 正式命名为 `fznet`（配置 `~/.runledger/credentials.toml` 与测试 marker 同步更新）；实测确认 `c7542` + 默认账户组合无需额外 `--account=brsc` 即可成功 | 账号/分区组合有严格绑定，勿随意指定 `--account=brsc` 搭配 `b8168` 等未授权组合 |

**原有 Canary 回归（`tests/test_canary.py`）**：在四目标授权下运行 `pytest tests/test_canary.py --canary --canary-target 429pro --canary-target B5070 --canary-target scnet --canary-target fznet` 结果为 **4 passed, 1 skipped**（E01 注释持久化、E03 远端 Python 版本、E02 存储访问、E04 GPU GRES 宣告全过；E06 因本机 `~/.ssh/config` 未配置 `429pro`/`429e` Host 别名按设计优雅 skip，保持 12 项离线门禁计数不变）。

**离线回归套件（最终全量，2026-12-26）**：
- **Windows 11（Python 3.12.11，`mcp 2.3.0` 已装）**：`python -B -m pytest --ignore=tests/test_canary.py -m "not integration and not canary" -ra` → **271 passed, 34 skipped, 4 deselected, 0 failed**（跳过项全部为 POSIX-only `local_backend` shim 测试，已用 WSL 补测；4 个 deselected 即 `test_canary_v010.py` 的真实 Canary 用例，`test_canary_gating.py` 12 项门禁全过）。
- **WSL Ubuntu 24.04（Python 3.12.3，未装 `mcp`）**：同一命令 → **295 passed, 2 skipped, 4 deselected, 0 failed**（缺 `mcp` 时 `tests/test_mcp.py` 整文件按 `RL-110` 预期 `importorskip` 跳过，POSIX 垫片测试全部实际运行并通过；缺少 `mcp` 时的版本号回归测试亦正常通过）。
- **远端清理核验**：4 台集群 `squeue -u $USER` 均无任何作业；`~/runledger-canary/` 下无残留 `rl-canary-*` 目录；`~/.cache/runledger/` 仅保留设计内的内容寻址缓存（`rl_agent_*.py`、`run_agent_*.sh`）。

## 5. 已知边界与后续建议

1. **`fznet` 排队时间与账号/分区绑定**：本轮实测 `fznet` 在 `c7542`（未额外指定 `--account`）约 90 秒观察窗内即完成执行并通过产物验收（`job_id=315456`）。共享超算繁忙时段作业仍可能在 90 秒观察窗内排队，此时 Canary 按设计验证**排队取消闭环**（`cancel_requested=True` 且实时 Slurm 状态为 `CANCELLED`/`COMPLETING` 或已离开队列），而不是强判产物成功，测试输出会明确说明。若用户环境要求显式 `--account`，可设置环境变量 `RUNLEDGER_CANARY_ACCOUNT_FZNET=brsc`（该变量同时作用于裸 SSH 对照作业和 `spec_dict["resources"]["account"]`），并务必选用该账号有权限的分区组合。
2. **`429pro` / `B5070` 的 `/home` 非共享**：日常业务提交不要把 `workdir` 放在 `/home`（以及 `scnet` 的 `/tmp`）。请将 `workdir` 放在 `429pro` 的 `/nfs_hdd/...`、`B5070` 的 `/nfs_ssd/...`（或 `/workspace`）等共享存储上，并在 profile 中设置 `allowed_workdir_root = "/nfs_hdd"` 或 `"/nfs_ssd"` 让 `SubmissionPlan` 编译阶段强制约束 `workdir` 根目录。
3. **无 `sacct` 集群的 `MinJobAge` 短清理窗口**：`429pro` 与 `B5070` 无 accounting，队列记录保留时间短。作业结束离开 `squeue` 后主要依赖共享盘上的 `receipt.exited.json` 判定完成与退出码；这也进一步要求 `workdir` 必须在共享盘，且调用方在收到未决状态后及时 `reconcile`。
4. **Magpie 旧会话重启提醒**：虽然 Magpie Library 与各 Agent 配置文件已全部更新并通过 `hub: "direct"` 生效，但**已启动的旧 Agent 会话**仍缓存着启动时的工具列表/stdio 连接。要让 `runledger-gml` 的 9 个新工具与全局 `credentials.toml` 在会话内生效，请重启对应 Agent 会话（不要指望运行中的旧会话自动热更新 MCP 工具定义）。
5. **scnet 私钥到期维护**：本机 `~/.ssh/id_rsa_scnet` 对应平台密钥有效期至 **2027-03-26**。建议提前在到期前 1–2 周在 scnet 平台续期并重新下载替换，替换后重新执行 `icacls` 收紧权限，避免到期后所有免交互任务突然报 `Permission denied (publickey)`。


## 6. 异源模型独立审查与 0.1.2 通用回流（2026-12-26）

重启会话后用户要求验证新 MCP 工具与全局配置是否生效，并邀请不同源模型独立审查，重点从“其他用户和全新环境”视角审查硬编码（私有服务器 `429pro`/`B5070`/`fznet` 不应绑架包默认假设；公共平台 `scnet` 可保留）。

### 6.1 MCP 与全局配置生效核验（含一个关键进程托管细节）

- 重启对话后，工具列表确认为 **9 个工具**（`rl_list`/`rl_status`/`rl_show_intent`/`rl_doctor`/`rl_preview_submit`/`rl_preview_cancel`/`rl_submit`/`rl_cancel`/`rl_reconcile`），`rl_doctor` 读取的配置文件为全局 `~/.runledger/credentials.toml`。
- **发现宿主进程复用现象**：当前会话 `rl_doctor` 返回的 `process_loaded.service_pid` 为 `22412`（创建于 19:30:25），其父进程是 **19:30:24 启动的 Codex `app-server`（PID 42752）**，因此该会话连到的 MCP 子进程内存代码仍是 `0.1.0`。在 Orca 界面里“重开会话”不会杀掉已有 Codex `app-server`，故其托管的 MCP 子进程不会重启。
- **独立全新进程核验通过**：按 Magpie 配置完全相同的新命令（不带 PYTHONPATH）在干净 venv/新 stdio 子进程中启动，`serverInfo.version = "0.1.2"`、`rl_doctor` 的 `package_version = "0.1.2"`、读取 `~/.runledger/credentials.toml`、工具数 9 个。Magpie `runledger-gml` 已设 `hub: "direct"`，所有 7 个支持 user-wide MCP 的客户端配置文件（`.claude.json`、`~/.codex/config.toml`、opencode.json、copilot mcp-config.json、Trae CN mcp.json、Zed settings.json、dsh 三份 cordis.patch.yml）均已确认是 stdio 直连新参数，无 `delivery_submit`、无 `PYTHONPATH` 残留。

### 6.2 三位异源审查员结论与处置对照

审查员分别为 **Anthropic Claude Sonnet 5.5**（新用户可移植性与硬编码）、**OpenAI GPT-6.3 Astra**（MCP/CLI 契约与审批安全）、**智谱 GLM-5.3-Flash**（新用户上手体验、文档与测试硬编码）。全部只读、未触碰真实集群与真实账本。

| 审查来源 | 发现的问题（严重度） | 处置与验证 |
|---|---|---|
| GPT + 主控实测 | **P0**：`rl_preview_submit` 的 `resources_summary` 参数仅原样回显字符串、完全不写入 `#SBATCH`，传 `time=5m` 结果 `time_limit_min` 仍为 `60` | **已修**：MCP 新增结构化 `resources` 参数（说明文档明确字段与单位）透传给 `RunService.preview_submit(resources=...)` 合并写入最终脚本；旧 `resources_summary` 兼容解析明确的 `key=value` 写法并附废弃警告，无法解析时立即返回 `invalid_resources_summary` 错误，绝不静默忽略。 |
| Claude + GPT + 主控 | **P0**：零配置 `DEFAULT_CLUSTERS` 硬编码私有主机 `"429pro"`，新用户无配置直接跑 `doctor` 会默认发起 `ssh 429pro`（在作者机器上即连私有 IP）；`runledger doctor --cluster <不存在>` 还会因 KeyError 崩溃 | **已修**：`DEFAULT_CLUSTERS = {}`；无配置时返回 `ok=false` 和明确配置路径指引（CLI 退出码 4），绝不发起任何外部命令；`runledger config init` 写入全注释模板（通用集群 + scnet 公开平台占位示例）；修复 CLI `doctor` 错误分支 KeyError。 |
| Claude | **P0/P1**：`ResourceSpec` 默认 `partition="partCPU"` 是私有集群专属分区名，换个叫 `compute`/`normal` 的集群会默认生成错误 `--partition` | **已修**：新接口 `ResourceSpec.partition` 默认改为 `""`（省略 `--partition`，使用 Slurm 自身默认分区），`None` 亦归一化为 `""`。同时新增通用 profile 字段 `default_partition` 与 `account`（如本机 scnet 配 `default_partition = "Agent2"`），当脚本与显式 `resources` 均未写分区时自动补齐。按 Q5 承诺，`SlurmConfig`/`get_cpu_config()` 等已废弃旧 API 保留 `partCPU` 默认并带 `DeprecationWarning` 到 `0.2.x`。 |
| GPT | **P1**：MCP 9 个工具只捕获 `RunServiceError`，底层 `OSError`/超时等未预期异常会裸抛到 MCP 协议层（触发 `is_error=True` 或无友好 JSON） | **已修**：MCP 工具统一通过 `_exception_json` 兜底，业务错误保持原错误码，意外异常转为 `{"success": false, "error": "internal_error", "message": ...}` JSON，绝不向 MCP 客户端泄漏 traceback。 |
| GPT | **P2**：跨集群传错 `approval_digest` 时错误提示误导为“配置已变化”，或与找不到凭据混淆 | **已修**：`_find_grant` 只读探测已存在账本，跨集群传错明确返回 `approval_cluster_mismatch`（含 `expected_cluster` 和 `requested_cluster`）；`doctor` 计算路径不再实例化 Ledger 从而在磁盘创建空 `ledger.db`。 |
| GPT | CLI `submit` 不能方便地传分区/时间等覆盖参数 | **已修**：CLI `submit` 新增 `--partition`、`--account`、`--time`、`--cpus`、`--mem-gb`（复用 `RunService.build_plan` 纯本地编译，dry-run 零磁盘写入；`--yes` 走同一计划执行）。同时修复 `_parse_time_min` 不支持 Slurm 标准 `HH:MM`（如 `02:00`）的问题，兼容 `30m`/`2h`/`D-HH:MM:SS`。 |
| GLM + Claude + GPT | **P0/P1**：README 主路径直接展示私有服务器 IP/用户名/个人 NFS 路径、`C:\ProgramData\miniconda3\python.exe` + `PYTHONPATH=D:\...` 的 Magpie 路径，scnet 个人密钥到期日；`examples/submit_spec.toml`、`examples/fingerprint.py` 硬编码 `429pro`、`partCPU`、`/nfs_hdd/...` | **已修**：README 主路径改为通用占位符示例 + scnet 公开平台示例（用户名占位符 `your_scnet_account`，不含个人密钥到期日期）+ 平台无关的 MCP client 配置（说明本机特定配置仅在运维记录中存档，不供新用户照搬）。私有服务器实测信息集中在 `docs/development/canary-rollout.md` 作为交付档案保留。示例文件改为中性占位（`my-hpc`、`compute`、`/scratch/your_user/...`）。源码 docstring 与 `__author__` 改为通用描述（`Run Ledger contributors`）。`.gitignore` 新增 `credentials.toml`、`.runledger/` 和常见私钥文件名模式。 |
| GLM | **P1**：Canary 测试只能测写死的 4 个私有集群名，外部用户要测自己的集群必须改源码 | **已修**：新增通用测试用例 `test_canary_v010_generic_profile`（配合 `RUNLEDGER_CANARY_GENERIC_PROFILE=<你的profile>` 和同名 `--canary-target` 双重授权运行，默认严格 skip，不破坏原 12 项门禁断言）。 |
| Claude | 称“本机 SQLite 账本目录未按集群隔离、多集群会写同一个 `ledger.db`” | **核验为误报**：`_default_ledger_path(cluster)` 已按 `~/.runledger/clusters/<cluster>/ledger.db` 按集群隔离（实测 `rl_doctor` 输出证实），未做无必要改动。 |

### 6.3 0.1.2 验证记录

- 新增外部行为测试文件 `tests/test_portability_and_contract.py`（8 个用例，全部离线隔离，断言零 SSH 调用、stdout JSON、退出码、最终脚本字节和调度器行为）。
- Windows 全量离线套件（含 `mcp 2.3.0`）：全部通过（见交接摘要最终精确计数）。
- WSL Ubuntu 24.04 无 `mcp` 环境：POSIX 本地 shim 测试全部实际运行通过，`mcp` 相关用例按预期 `importorskip` 跳过。
- 干净 venv 安装本地构建的 `run_ledger-0.1.2-py3-none-any.whl`（不带 `PYTHONPATH`）验证：包导入自 `venv/Lib/site-packages`、`__version__` 与 `metadata.version` 均为 `0.1.2`、`python -m runledger.mcp --version` 正常返回 `run-ledger-mcp 0.1.2`、MCP stdio 握手返回 9 工具且 `rl_preview_submit` 传 `resources={"time_limit_min": "30m"}` 与 scnet profile `default_partition="Agent2"` 正确生成 `#SBATCH --partition=Agent2` 和 `#SBATCH --time=30`。

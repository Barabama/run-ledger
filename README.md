# Run Ledger

可追溯的 Slurm 作业生命周期管理，面向 Python 科学计算生态与 AI Agent。

## 特性（规划中）

- **stdlib-only 核心**：无运行时第三方依赖
- **幂等提交**：`intent_key`（命令 + 工作目录 + 输入清单 + 预期产物）
- **三态提交**：`SUBMITTED` / `REJECTED` / `SUBMISSION_UNKNOWN`
- **按 token 对账**：`sbatch --comment rl:<token>`，不依赖 `sacct`
- **SQLite 账本**：权威账本位于登录节点，Windows 客户端经 SSH 访问
- **产物验收**：预期产物独立注册检查器

## 安装（开发）

```bash
python -m venv .venv
.venv/Scripts/activate        # Windows
pip install -e ".[dev]"
```

## 状态

Phase 1（数据模型、指纹、SQLite 账本、Fake 后端）骨架。CLI 命令将在 Phase 2 提供。

## 许可

MIT。见 `LICENSE`。

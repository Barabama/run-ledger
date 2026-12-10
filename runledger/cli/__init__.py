"""
Run Ledger 命令行接口（Phase 1：骨架）

本包只提供命令入口与参数解析骨架，业务逻辑一律委托给核心 API
（``runledger.ledger`` / ``runledger.backends``）。Phase 2 再实现
docs/planning/07-cli-and-mcp-tools.md 中的全部命令。

用法::

    python -m runledger.cli --version
    runledger --version
"""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from .. import __version__

# 07 §1 命令表（Phase 2 逐个接入；此处仅用于 --help 展示与参数骨架）
READ_COMMANDS = ("status", "list", "show", "logs", "artifacts", "validate", "collect", "doctor")
WRITE_COMMANDS = ("submit", "cancel", "reconcile", "resolve")
CONFIG_COMMANDS = ("config",)

EXIT_OK = 0
EXIT_BUSINESS_FAILURE = 1
EXIT_TRANSPORT_FAILURE = 2
EXIT_NEEDS_RECONCILE = 3
EXIT_USAGE = 4


def build_parser() -> argparse.ArgumentParser:
    """构造 CLI 参数解析器（骨架）"""
    parser = argparse.ArgumentParser(
        prog="runledger",
        description="Run Ledger：可追溯的 Slurm 作业生命周期管理",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"runledger {__version__}",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        help="以 JSON 输出（与 MCP 共用 schema）",
    )

    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    sub.add_parser("status", help="查询单个作业状态").add_argument(
        "target", help="attempt_id | intent_key | job_id"
    )
    sub.add_parser("list", help="列出 intents/attempts")
    sub.add_parser("show", help="显示 intent 详情").add_argument("intent_key")
    sub.add_parser("logs", help="拉取作业日志尾部").add_argument("attempt_id")
    sub.add_parser("artifacts", help="列出预期产物与验收状态").add_argument("attempt_id")
    sub.add_parser("validate", help="运行产物验收").add_argument("attempt_id")
    sub.add_parser("collect", help="下载产物（0.2）").add_argument("attempt_id")
    sub.add_parser("doctor", help="环境自检")

    submit = sub.add_parser("submit", help="提交作业（默认 dry-run）")
    submit.add_argument("spec", help="spec.toml 路径")
    submit.add_argument("--yes", action="store_true", help="真正执行")
    submit.add_argument("--force", action="store_true", help="强制重新提交")
    submit.add_argument("--reason", default=None, help="强制提交原因（写入审计日志）")

    sub.add_parser("cancel", help="取消作业").add_argument("target")
    sub.add_parser("reconcile", help="对账 SUBMISSION_UNKNOWN 状态")
    sub.add_parser("resolve", help="人工裁决").add_argument("attempt_id")

    config = sub.add_parser("config", help="配置管理")
    config.add_argument("action", choices=["init", "check"])

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    """
    CLI 入口。

    Phase 1 只实现 ``--version`` 与参数解析；具体命令在 Phase 2 接入。
    未实现的命令返回退出码 4（参数/配置错误语义的占位），并给出提示。
    """
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command is None:
        parser.print_help()
        return EXIT_OK

    print(
        f"runledger {__version__}: 命令 '{args.command}' 尚未实现（Phase 2 提供）",
        file=sys.stderr,
    )
    return EXIT_USAGE


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

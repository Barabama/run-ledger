"""
Run Ledger 命令行接口（Phase 2：完整实现）

命令分组：
- 读命令：status, list, show, logs, artifacts, validate, doctor
- 写命令：submit, cancel, reconcile, resolve
- 配置命令：config

所有命令通过 SSHBackend 或 LocalBackend 与远端 helper 通信，
业务逻辑委托给 ``runledger.ledger`` / ``runledger.backends``。
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import List, Optional

from .. import __version__
from ..config import Config, ConfigError, get_config, init_config
from ..models import AttemptState

READ_COMMANDS = ("status", "list", "show", "logs", "artifacts", "validate", "collect", "doctor")
WRITE_COMMANDS = ("submit", "cancel", "reconcile", "resolve")
CONFIG_COMMANDS = ("config",)

EXIT_OK = 0
EXIT_BUSINESS_FAILURE = 1
EXIT_TRANSPORT_FAILURE = 2
EXIT_NEEDS_RECONCILE = 3
EXIT_USAGE = 4


def _build_backend(cluster_name: Optional[str]):
    """根据集群名构建 SSHBackend 实例。"""
    from ..backends.ssh import SSHBackend

    config = get_config()
    cluster = config.get_cluster(cluster_name)
    return SSHBackend(**cluster.to_ssh_config())


def _emit_json(data, indent: int = 2) -> None:
    """输出 JSON（UTF-8，兼容 Windows gbk 控制台）。"""
    try:
        sys.stdout.write(json.dumps(data, ensure_ascii=False, indent=indent) + "\n")
    except UnicodeEncodeError:
        sys.stdout.write(json.dumps(data, ensure_ascii=True, indent=indent) + "\n")


def build_parser() -> argparse.ArgumentParser:
    """构造 CLI 参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="runledger",
        description="Run Ledger：可追溯的 Slurm 作业生命周期管理",
    )
    parser.add_argument("--version", action="version", version=f"runledger {__version__}")

    # 公共参数：通过 parent parser 传入每个子命令，
    # 使 `runledger config check --json` 与 `runledger --json config check` 等价。
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", action="store_true", default=False, help="以 JSON 输出（与 MCP 共用 schema）")
    common.add_argument("--cluster", default=None, help="集群名称（默认取配置文件 default）")

    parser.add_argument("--json", action="store_true", default=False, help=argparse.SUPPRESS)
    parser.add_argument("--cluster", default=None, help=argparse.SUPPRESS)

    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    # 读命令
    p_status = sub.add_parser("status", help="查询单个作业状态", parents=[common])
    p_status.add_argument("target", help="attempt_id | intent_key | job_id")

    p_list = sub.add_parser("list", help="列出 intents/attempts", parents=[common])
    p_list.add_argument("--limit", type=int, default=20)

    p_show = sub.add_parser("show", help="显示 intent 详情", parents=[common])
    p_show.add_argument("intent_key")

    p_logs = sub.add_parser("logs", help="拉取作业日志尾部", parents=[common])
    p_logs.add_argument("attempt_id")

    p_artifacts = sub.add_parser("artifacts", help="列出预期产物与验收状态", parents=[common])
    p_artifacts.add_argument("attempt_id")

    p_validate = sub.add_parser("validate", help="运行产物验收", parents=[common])
    p_validate.add_argument("attempt_id")

    p_doctor = sub.add_parser("doctor", help="环境自检", parents=[common])

    # 写命令
    p_submit = sub.add_parser("submit", help="提交作业（默认 dry-run）", parents=[common])
    p_submit.add_argument("spec", help="spec.toml 路径")
    p_submit.add_argument("--yes", action="store_true", help="真正执行")
    p_submit.add_argument("--force", action="store_true", help="强制重新提交")
    p_submit.add_argument("--reason", default=None, help="强制提交原因（写入审计日志）")

    p_cancel = sub.add_parser("cancel", help="取消作业", parents=[common])
    p_cancel.add_argument("target", help="attempt_id | job_id")

    p_reconcile = sub.add_parser("reconcile", help="对账 SUBMISSION_UNKNOWN 状态", parents=[common])
    p_reconcile.add_argument("target", help="attempt_id | attempt_token")

    p_resolve = sub.add_parser("resolve", help="人工裁决", parents=[common])
    p_resolve.add_argument("attempt_id")
    p_resolve.add_argument("--state", required=True, help="目标状态（如 SUCCEEDED / FAILED）")

    # 配置命令
    p_config = sub.add_parser("config", help="配置管理", parents=[common])
    p_config.add_argument("action", choices=["init", "check", "list"])

    # watch
    p_watch = sub.add_parser("watch", help="轮询作业直到终态", parents=[common])
    p_watch.add_argument("job_ids", nargs="+", help="Job ID 列表")
    p_watch.add_argument("--interval", type=float, default=15.0, help="轮询间隔（秒）")
    p_watch.add_argument("--timeout", type=float, default=3600.0, help="总超时（秒）")

    return parser


def _cmd_submit(args) -> int:
    """提交作业（默认 dry-run，--yes 真正执行）。"""
    import tomllib
    from pathlib import Path

    if not Path(args.spec).exists():
        print(f"错误: spec 文件不存在: {args.spec}", file=sys.stderr)
        return EXIT_USAGE

    try:
        with open(args.spec, "rb") as f:
            spec = tomllib.load(f)
    except (tomllib.TOMLDecodeError, OSError) as exc:
        print(f"错误: 无法解析 spec: {exc}", file=sys.stderr)
        return EXIT_USAGE

    if not args.yes:
        print("dry-run: 将提交以下作业（加 --yes 执行）")
        _emit_json(spec)
        return EXIT_OK

    backend = _build_backend(args.cluster)
    result = backend.submit(spec.get("job_script", ""), spec.get("attempt_token", ""))

    if args.json:
        _emit_json(result.__dict__)
    else:
        state = getattr(result, "state", None)
        print(f"job_id: {result.job_id}")
        print(f"attempt_id: {result.attempt_id}")
        print(f"state: {state}")

    if state in (AttemptState.SUBMISSION_UNKNOWN, AttemptState.NEEDS_RECONCILE):
        return EXIT_NEEDS_RECONCILE
    if state == AttemptState.REJECTED:
        return EXIT_BUSINESS_FAILURE
    return EXIT_OK


def _cmd_status(args) -> int:
    """查询单个作业状态。"""
    backend = _build_backend(args.cluster)
    target = args.target
    try:
        if target.isdigit():
            state = backend.get_attempt_state(target)
            _emit_json({"target": target, "state": state.name if hasattr(state, "name") else str(state)})
        else:
            state = backend.get_attempt_state(target)
            _emit_json({"target": target, "state": state.name if hasattr(state, "name") else str(state)})
    except Exception as exc:
        print(f"查询失败: {exc}", file=sys.stderr)
        return EXIT_TRANSPORT_FAILURE
    return EXIT_OK


def _cmd_cancel(args) -> int:
    """取消作业。"""
    backend = _build_backend(args.cluster)
    target = args.target
    job_id = target if target.isdigit() else None
    if job_id is None:
        print("错误: cancel 需要数字 job_id（当前 attempt_id 查询不支持自动映射）", file=sys.stderr)
        return EXIT_USAGE
    ok = backend.scancel(job_id)
    _emit_json({"job_id": job_id, "cancelled": ok})
    return EXIT_OK if ok else EXIT_BUSINESS_FAILURE


def _cmd_reconcile(args) -> int:
    """对账 SUBMISSION_UNKNOWN 状态。"""
    backend = _build_backend(args.cluster)
    result = backend.reconcile(args.target)
    data = result if isinstance(result, dict) else getattr(result, "__dict__", {"result": str(result)})
    _emit_json(data)
    return EXIT_OK


def _cmd_watch(args) -> int:
    """轮询作业直到终态。"""
    from ..watcher import watch_jobs

    backend = _build_backend(args.cluster)
    job_ids = [int(j) for j in args.job_ids if j.isdigit()]
    if not job_ids:
        print("错误: watch 需要至少一个数字 job_id", file=sys.stderr)
        return EXIT_USAGE

    result = watch_jobs(
        backend,
        job_ids,
        interval_sec=args.interval,
        timeout_sec=args.timeout,
        verbose=not args.json,
    )
    _emit_json(result.as_dict())
    return EXIT_OK if result.all_done else EXIT_BUSINESS_FAILURE


def _cmd_config(args) -> int:
    """配置管理。"""
    if args.action == "init":
        init_config()
        return EXIT_OK
    elif args.action == "check":
        try:
            config = get_config()
            _emit_json({"ok": True, "clusters": config.list_clusters()})
            return EXIT_OK
        except ConfigError as exc:
            print(f"配置错误: {exc}", file=sys.stderr)
            return EXIT_BUSINESS_FAILURE
    elif args.action == "list":
        config = get_config()
        _emit_json({"clusters": config.list_clusters()})
        return EXIT_OK
    return EXIT_USAGE


def _cmd_doctor(args) -> int:
    """环境自检。"""
    backend = _build_backend(args.cluster)
    sacct = backend.sacct_available()
    _emit_json({"cluster": args.cluster, "sacct_available": sacct})
    return EXIT_OK


def main(argv: Optional[List[str]] = None) -> int:
    """CLI 入口。"""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command is None:
        parser.print_help()
        return EXIT_OK

    try:
        if args.command == "submit":
            return _cmd_submit(args)
        elif args.command == "status":
            return _cmd_status(args)
        elif args.command == "cancel":
            return _cmd_cancel(args)
        elif args.command == "reconcile":
            return _cmd_reconcile(args)
        elif args.command == "watch":
            return _cmd_watch(args)
        elif args.command == "config":
            return _cmd_config(args)
        elif args.command == "doctor":
            return _cmd_doctor(args)
        else:
            print(f"命令 '{args.command}' 尚未实现", file=sys.stderr)
            return EXIT_USAGE
    except ConfigError as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except Exception as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return EXIT_TRANSPORT_FAILURE


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

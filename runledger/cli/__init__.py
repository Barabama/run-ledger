"""Run Ledger 命令行接口（0.1.0 统一入口）。

所有命令委托给同一个 :class:`runledger.service.RunService`，与 Python SDK 和 MCP
共享计划编译、审批凭据、幂等认领、对账与验收规则。CLI 不自行实现重试策略。

退出码约定（稳定、与 ``--json`` 正交）：
- ``0``：成功（预览成功、提交被接受或幂等复用成功、状态查询成功且非未决、全部 watch 成功）
- ``1``：明确业务失败（sbatch 拒绝、策略阻止重投、产物验收失败、取消未生效、未找到目标）
- ``2``：连接/传输/查询执行失败（SSH 失败、远端 helper 不可达、调度器查询失败）
- ``3``：结果未决、需要优先对账（``SUBMISSION_UNKNOWN`` / ``NEEDS_RECONCILE`` 或 watch 超时未完成）
- ``4``：命令行用法/配置/计划参数错误（未执行任何远端操作）
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any, List, Optional
from uuid import UUID

from ..config import ClusterConfig, Config, ConfigError, get_config, init_config
from ..models import AttemptState
from ..planning import SubmissionPlan, target_key_for
from ..errors import PlanError
from ..service import (
    EXIT_BUSINESS,
    EXIT_NEEDS_RECONCILE,
    EXIT_OK,
    EXIT_TRANSPORT,
    EXIT_USAGE,
    RunService,
    RunServiceError,
)

EXIT_OK = EXIT_OK
EXIT_BUSINESS_FAILURE = EXIT_BUSINESS
EXIT_TRANSPORT_FAILURE = EXIT_TRANSPORT
EXIT_NEEDS_RECONCILE = EXIT_NEEDS_RECONCILE
EXIT_USAGE = EXIT_USAGE

READ_COMMANDS = ("status", "list", "validate", "doctor", "config")
WRITE_COMMANDS = ("submit", "cancel", "reconcile")
CONFIG_COMMANDS = ("config",)


def _package_version() -> str:
    from .. import __version__
    return __version__


class _CLIParser(argparse.ArgumentParser):
    def parse_args(self, args=None, namespace=None):
        try:
            parsed = super().parse_args(args, namespace)
        except SystemExit as exc:
            # argparse 在非法参数时默认 sys.exit(2)；统一映射为 EXIT_USAGE(4)（--help/--version 仍为 0）
            code = int(exc.code or 0)
            if code == 0:
                raise
            raise RunServiceError("命令行参数错误", code="invalid_arguments", kind="usage") from None
        names = (getattr(parsed, "global_clusters", None) or []) + (getattr(parsed, "command_clusters", None) or [])
        non_empty = [n for n in names if n is not None]
        if len(set(non_empty)) > 1:
            raise ConfigError(f"--cluster 参数冲突: {non_empty!r}")
        parsed.cluster = non_empty[0] if non_empty else None
        # 合并子命令 --json 与全局 --json
        sub_json = getattr(parsed, "command_json", None)
        parsed.json = bool(getattr(parsed, "global_json", False) or sub_json)
        return parsed


def _build_backend(cluster: ClusterConfig):
    """构建 helper 模式使用的远端后端（保留公开辅助函数供调用方使用）。"""
    from ..backends.ssh import SSHBackend

    cfg = cluster.to_ssh_config()
    identity = cfg.pop("identity_file", None)
    if identity:
        cfg["ssh_key"] = identity
    return SSHBackend(**cfg)


def _json_default(value: Any):
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (UUID, Path)):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, "to_dict") and callable(value.to_dict):
        return value.to_dict()
    raise TypeError(f"无法序列化 {type(value).__name__}")


def _emit_json(data: Any, indent: int = 2) -> None:
    try:
        sys.stdout.write(json.dumps(data, ensure_ascii=False, indent=indent, default=_json_default) + "\n")
        sys.stdout.flush()
    except UnicodeEncodeError:
        sys.stdout.write(json.dumps(data, ensure_ascii=True, indent=indent, default=_json_default) + "\n")
        sys.stdout.flush()


def _emit_error_human(message: str, code: str = "") -> None:
    prefix = f"[{code}] " if code else ""
    print(f"错误: {prefix}{message}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = _CLIParser(
        prog="runledger",
        description="Run Ledger：可追溯、幂等的 Slurm 作业生命周期账本",
    )
    parser.add_argument("--version", action="version", version=f"runledger {_package_version()}")
    parser.add_argument("--json", dest="global_json", action="store_true", default=False, help=argparse.SUPPRESS)
    parser.add_argument("--cluster", dest="global_clusters", action="append", default=[], help=argparse.SUPPRESS)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", dest="command_json", action="store_true", default=False, help="以 JSON 格式输出")
    common.add_argument("--cluster", dest="command_clusters", action="append", default=[],
                        metavar="CLUSTER", help="目标集群名称（写操作需明确指定或在配置中设置 default）")

    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    p_submit = sub.add_parser("submit", help="预览或提交作业（默认 dry-run 预览，不产生任何远端提交）", parents=[common])
    p_submit.add_argument("spec", nargs="?", help="提交规格 TOML 文件路径（编译意图/脚本为统一 SubmissionPlan）")
    p_submit.add_argument("--script", help="直接提供本地 Slurm 脚本文件路径（替代 spec.toml）")
    p_submit.add_argument("--workdir", help="远端工作目录（绝对路径；若脚本/spec 已声明必须一致）")
    p_submit.add_argument("--approval-digest", default=None, help="使用预览返回的一次性审批凭据执行（跨进程有效）")
    p_submit.add_argument("--yes", action="store_true", help="确认执行提交（未传 --approval-digest 时按本地幂等计划直接认领提交）")
    p_submit.add_argument("--force", action="store_true", help="不支持强制重投（传入将明确报错）")
    p_submit.add_argument("--reason", default=None, help="与 --force 配套（当前不支持）")
    p_submit.add_argument("--partition", help="指定/覆盖分区（写入最终脚本 #SBATCH --partition；不填则用脚本或集群默认分区）")
    p_submit.add_argument("--account", help="指定/覆盖 Slurm 账户（写入 #SBATCH --account）")
    p_submit.add_argument("--time", dest="time_limit", help="最长运行时间，分钟数或 HH:MM:SS（如 30 或 02:00:00）")
    p_submit.add_argument("--cpus", type=int, help="每任务 CPU 数（写入 #SBATCH --cpus-per-task）")
    p_submit.add_argument("--mem-gb", type=float, help="内存（GiB，写入 #SBATCH --mem）")

    p_status = sub.add_parser("status", help="查询 attempt、intent 或 job_id 的状态", parents=[common])
    p_status.add_argument("target", help="attempt_id | job_id | intent_key")

    p_list = sub.add_parser("list", help="列出集群当前队列中的作业（含非 RunLedger 提交的作业）", parents=[common])
    p_list.add_argument("--limit", type=int, default=50)
    p_list.add_argument("--local", action="store_true", help="改列本机账本中的 attempt 记录")

    p_validate = sub.add_parser("validate", help="对 attempt 的预期产物执行通用验收", parents=[common])
    p_validate.add_argument("target", help="attempt_id | job_id")

    p_cancel = sub.add_parser("cancel", help="取消指定 job_id（或凭取消预览 digest）", parents=[common])
    p_cancel.add_argument("target", nargs="?", help="job_id 或本账本中的 attempt_id")
    p_cancel.add_argument("--approval-digest", default=None, help="preview_cancel 生成的取消凭据")

    p_reconcile = sub.add_parser("reconcile", help="按 token/attempt/job_id 对账并写回最新证据", parents=[common])
    p_reconcile.add_argument("target", help="attempt_id | attempt_token | job_id | intent_key")

    p_doctor = sub.add_parser("doctor", help="分层环境自检（配置/进程加载/远端连通/工具可用性）", parents=[common])
    p_doctor.add_argument("--local", action="store_true", help="仅检查本地配置与进程信息，不发起 SSH")

    p_config = sub.add_parser("config", help="配置管理", parents=[common])
    p_config.add_argument("action", choices=["init", "check", "list"])

    p_watch = sub.add_parser("watch", help="轮询一组 job_id 直到终态或超时", parents=[common])
    p_watch.add_argument("job_ids", nargs="+", help="Job ID 列表（按字符串处理）")
    p_watch.add_argument("--interval", type=float, default=15.0, help="轮询间隔秒数（默认 15）")
    p_watch.add_argument("--timeout", type=float, default=3600.0, help="最长等待秒数（默认 3600）")

    return parser


def _make_service() -> RunService:
    return RunService(config=get_config())


def _result_exit_code(data: dict, kind: str = "business") -> int:
    if kind == "usage":
        return EXIT_USAGE
    if kind == "transport":
        return EXIT_TRANSPORT
    if data.get("needs_reconcile") or kind == "reconcile":
        return EXIT_NEEDS_RECONCILE
    if data.get("outcome") == "rejected" or data.get("success") is False:
        return EXIT_BUSINESS
    return EXIT_OK


def _cmd_submit(args: argparse.Namespace, svc: RunService) -> int:
    if args.force or args.reason is not None:
        raise RunServiceError("不支持 --force / --reason 强制重投；如需重算请先确认无未决/活跃作业并通过新意图执行", code="force_unsupported", kind="usage")
    if args.approval_digest:
        if args.spec or args.script:
            raise RunServiceError("--approval-digest 已绑定预览脚本，不要再传 spec/--script（防止混淆已批准内容）", code="ambiguous_submit", kind="usage")
        if args.workdir or args.partition or args.account or args.time_limit or args.cpus is not None or args.mem_gb is not None:
            raise RunServiceError(
                "--approval-digest 已绑定预览时的脚本与 workdir/资源参数，不要同时传 --workdir/--partition/--account/--time/--cpus/--mem-gb（如需变更请重新预览）",
                code="ambiguous_submit", kind="usage",
            )
        result = svc.submit(approval_digest=args.approval_digest, cluster=args.cluster, caller="cli")
        if args.json:
            _emit_json(result)
        else:
            print(f"outcome: {result['outcome']}  state: {result['state']}  job_id: {result.get('job_id')}  attempt_id: {result['attempt_id']}")
            print(result.get("message", ""))
        return _result_exit_code(result, result.get("kind", "business"))

    if args.spec and args.script:
        raise RunServiceError("spec.toml 与 --script 不能同时传入", code="ambiguous_submit", kind="usage")
    resource_overrides: dict[str, Any] = {}
    for opt_key, value in (
        ("partition", args.partition),
        ("account", args.account),
        ("time_limit_min", args.time_limit),
        ("cpu", args.cpus),
        ("memory_gb", args.mem_gb),
    ):
        if value is not None:
            resource_overrides[opt_key] = value

    if args.spec:
        p = Path(args.spec)
        if not p.is_file():
            raise RunServiceError(f"spec 文件不存在: {args.spec}", code="spec_missing", kind="usage")
        plan = svc.build_plan(
            cluster=args.cluster, spec_file=str(p), resources=resource_overrides or None, workdir=args.workdir,
        )
    elif args.script:
        sp = Path(args.script)
        if not sp.is_file():
            raise RunServiceError(f"脚本文件不存在: {args.script}", code="script_missing", kind="usage")
        script_text = sp.read_text(encoding="utf-8")
        plan = svc.build_plan(
            cluster=args.cluster, job_script=script_text, workdir=args.workdir,
            resources=resource_overrides or None,
        )
    else:
        raise RunServiceError("submit 需要 spec.toml、--script 或 --approval-digest", code="missing_input", kind="usage")

    if not args.yes:
        if args.json:
            _emit_json({"dry_run": True, "cluster": plan.cluster, "plan_hash": plan.plan_hash, "plan": plan.to_dict(include_script=True)})
        else:
            print(f"dry-run (预览未提交): 集群={plan.cluster}  workdir={plan.workdir}  plan_hash={plan.plan_hash}")
            print(f"脚本 SHA-256: {plan.script_sha256}")
            print(f"防重保证: {plan.guarantees['cross_client_guarantee']}")
            print("--- 实际执行脚本 ---")
            print(plan.script, end="" if plan.script.endswith("\n") else "\n")
            print("--- 执行方式: 加 --yes 直接执行（本机幂等保护），或先通过 MCP/预览获取 approval_digest 审批执行 ---")
        return EXIT_OK

    result = svc.submit(plan=plan, cluster=plan.cluster, caller="cli")
    if args.json:
        _emit_json(result)
    else:
        print(f"outcome: {result['outcome']}  state: {result['state']}  job_id: {result.get('job_id')}  attempt_id: {result['attempt_id']}")
        print(result.get("message", ""))
    return _result_exit_code(result, result.get("kind", "business"))


def _cmd_status(args: argparse.Namespace, svc: RunService) -> int:
    data = svc.status(args.target, cluster=args.cluster)
    if args.json:
        _emit_json(data)
    else:
        if data.get("tracked_in_local_ledger"):
            print(f"attempt_id: {data['attempt_id']}  job_id: {data.get('job_id')}  state: {data['state']}")
            if data.get("reason"):
                print(f"reason: {data['reason']}")
        elif data.get("found"):
            print(f"job_id: {data['job_id']}  slurm_state: {data.get('slurm_state')}  (未纳入本机账本)")
        else:
            print(data.get("message") or "未找到对应记录")
    # 状态查询本身成功即返回 0（查无记录返回 1 业务未找到）
    if data.get("found") is False and not data.get("tracked_in_local_ledger"):
        return EXIT_BUSINESS
    return EXIT_OK


def _cmd_list(args: argparse.Namespace, svc: RunService) -> int:
    if args.limit < 1:
        raise RunServiceError("--limit 必须为正整数", code="invalid_argument", kind="usage")
    if args.local:
        cluster_name = args.cluster or svc.config().default_cluster or (svc.config().list_clusters()[0] if svc.config().list_clusters() else None)
        ledger = svc.ledger_for(cluster_name) if cluster_name else None
        items = []
        if ledger:
            from ..service import _serialize_attempt
            items = [_serialize_attempt(a) for a in ledger.list_attempts(limit=args.limit)]
        if args.json:
            _emit_json(items)
        else:
            for it in items:
                print(f"{it['attempt_id']}  job_id={it.get('job_id')}  state={it['state']}")
            if not items:
                print("本机账本暂无 attempt 记录")
        return EXIT_OK
    jobs = svc.list_jobs(cluster=args.cluster, limit=args.limit)
    if args.json:
        _emit_json(jobs)
    else:
        for j in jobs:
            mark = "RL" if j.get("tracked_in_local_ledger") else "--"
            print(f"{j.get('job_id'):>10}  {str(j.get('slurm_state') or j.get('state')):<12}  {str(j.get('partition')):<10}  {str(j.get('name'))}  [{mark}]")
        if not jobs:
            print("当前队列没有可见作业")
    return EXIT_OK


def _cmd_validate(args: argparse.Namespace, svc: RunService) -> int:
    data = svc.validate(args.target, cluster=args.cluster)
    if args.json:
        _emit_json(data)
    else:
        print(f"attempt_id={data['attempt_id']}  state={data['state']}  artifact_state={data['artifact_state']}")
        print(data.get("message", ""))
    if data.get("artifact_state") == "PENDING_EXECUTION":
        return EXIT_NEEDS_RECONCILE
    if data.get("artifact_state") in ("INVALID", "EXECUTION_FAILED") or data.get("state") == "artifact_invalid":
        return EXIT_BUSINESS
    return EXIT_OK


def _cmd_cancel(args: argparse.Namespace, svc: RunService) -> int:
    data = svc.cancel(target=args.target, approval_digest=args.approval_digest, cluster=args.cluster, caller="cli")
    if args.json:
        _emit_json(data)
    else:
        print(f"job_id={data['job_id']}  confirmed={data['confirmed']}  requested={data['cancel_requested']}  state={data.get('state')}")
        if data.get("message"):
            print(data["message"])
    return _result_exit_code(data, data.get("kind", "business"))


def _cmd_reconcile(args: argparse.Namespace, svc: RunService) -> int:
    data = svc.reconcile(args.target, cluster=args.cluster)
    if args.json:
        _emit_json(data)
    else:
        print(f"state={data.get('state')}  job_id={data.get('job_id')}  tracked={data.get('tracked_in_local_ledger')}")
        if data.get("message"):
            print(data["message"])
    if data.get("needs_reconcile"):
        return EXIT_NEEDS_RECONCILE
    if data.get("found") is False and not data.get("tracked_in_local_ledger"):
        return EXIT_BUSINESS
    if data.get("state") in ("failed", "timeout", "node_fail", "cancelled", "rejected", "lost", "artifact_invalid"):
        return EXIT_BUSINESS
    return EXIT_OK


def _cmd_doctor(args: argparse.Namespace, svc: RunService) -> int:
    report = svc.doctor(cluster=args.cluster, verify_remote=not args.local)
    if args.json:
        _emit_json(report)
    else:
        if not report.get("local_config", {}).get("ok"):
            print(f"local_config=FAILED  ok={report.get('ok')}")
            print(f"error: {report.get('error')}")
        else:
            lc = report["local_config"]
            print(f"cluster={report.get('cluster')}  ok={report.get('ok')}")
            print(f"mode={lc['mode']}  target={lc.get('user') or ''}@{lc['host']}  strict_host_key={lc.get('strict_host_key')}")
            pl = report.get("process_loaded") or {}
            if pl:
                print(f"ledger_db={pl.get('ledger_db')}  package={pl.get('package_version')}")
            print(f"remote_verification: {report.get('remote_verification')}")
            if report.get("warning"):
                print(f"warning: {report['warning']}")
    if not report.get("ok"):
        return EXIT_USAGE if not report.get("local_config", {}).get("ok", False) else EXIT_TRANSPORT
    return EXIT_OK


def _cmd_config(args: argparse.Namespace) -> int:
    if args.action == "init":
        init_config()
        if args.json:
            _emit_json({"ok": True})
        return EXIT_OK
    cfg = get_config()
    if args.action == "check":
        info = {
            "ok": True,
            "config_path": str(cfg._config_path) if cfg._config_path else None,
            "default_cluster": cfg.default_cluster,
            "clusters": cfg.list_clusters(),
        }
        if args.json:
            _emit_json(info)
        else:
            print(f"配置有效: default_cluster={info['default_cluster']}  clusters={', '.join(info['clusters'])}")
            print(f"config_path: {info['config_path']}")
        return EXIT_OK
    if args.action == "list":
        payload = {"default_cluster": cfg.default_cluster, "clusters": [c.to_dict() for c in cfg.clusters.values()]}
        if args.json:
            _emit_json(payload)
        else:
            print(f"default_cluster: {cfg.default_cluster}")
            for c in cfg.clusters.values():
                print(f"- {c.name}: host={c.host} user={c.user or '(默认)'} mode={c.mode}")
        return EXIT_OK
    return EXIT_USAGE


def _cmd_watch(args: argparse.Namespace, svc: RunService) -> int:
    from ..watcher import watch_jobs

    if not args.job_ids:
        raise RunServiceError("watch 需要至少一个 job_id", code="missing_target", kind="usage")
    bad = [j for j in args.job_ids if not str(j).isdigit()]
    if bad:
        raise RunServiceError(f"watch 仅接受数字 Slurm job_id（收到: {bad!r}）", code="invalid_argument", kind="usage")

    profile = svc.get_profile(args.cluster, require_explicit=False)
    gw = svc.gateway_for(profile.name)
    from ..backends.fake_slurm import FakeSlurmBackend
    from ..backends.ssh_direct import SshDirectBackend

    if isinstance(gw, (SshDirectBackend, FakeSlurmBackend)) or hasattr(gw, "squeue"):
        watch_backend = gw
    else:
        watch_backend = _HelperSqueueAdapter(gw)

    result = watch_jobs(
        watch_backend,
        [str(j) for j in args.job_ids],
        interval_sec=args.interval,
        timeout_sec=args.timeout,
        verbose=False,
    )
    payload = result.as_dict()
    if args.json:
        _emit_json(payload)
    else:
        for jid, st in payload["results"].items():
            print(f"{jid}: {st}")
        print(f"all_done={result.all_done} all_succeeded={result.all_succeeded} timed_out={result.timed_out}")
    if result.all_succeeded:
        return EXIT_OK
    if result.timed_out or not result.all_done or any(
        AttemptState(s) in (AttemptState.SUBMISSION_UNKNOWN, AttemptState.NEEDS_RECONCILE) for s in payload["results"].values()
    ):
        return EXIT_NEEDS_RECONCILE
    return EXIT_BUSINESS


class _HelperSqueueAdapter:
    """把远端 helper 的原始 squeue JSON 适配成 watcher 的批量后端接口。"""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    def squeue(self):
        from ..models import JobRecord
        raw = self._backend._call_helper({"action": "squeue"})
        return [
            JobRecord(job_id=str(j.get("job_id")), slurm_state=str(j.get("slurm_state") or j.get("state") or "RUNNING"))
            for j in (raw.get("jobs") or [])
        ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    json_requested = bool(argv and "--json" in argv) or ("--json" in sys.argv[1:])
    try:
        args = parser.parse_args(argv)
        json_requested = bool(getattr(args, "json", False))
        if args.command is None:
            parser.print_help()
            return EXIT_OK

        if args.command == "config":
            return _cmd_config(args)

        svc = _make_service()
        dispatch = {
            "submit": _cmd_submit,
            "status": _cmd_status,
            "list": _cmd_list,
            "validate": _cmd_validate,
            "cancel": _cmd_cancel,
            "reconcile": _cmd_reconcile,
            "watch": _cmd_watch,
            "doctor": _cmd_doctor,
        }
        handler = dispatch.get(args.command)
        if handler is None:
            raise RunServiceError(f"未知命令 '{args.command}'", code="unknown_command", kind="usage")
        return handler(args, svc)
    except RunServiceError as exc:
        if json_requested:
            _emit_json(exc.to_dict())
        else:
            _emit_error_human(exc.message, exc.code)
        return exc.exit_code()
    except ConfigError as exc:
        if json_requested:
            _emit_json({"success": False, "error": "config_error", "message": str(exc)})
        else:
            _emit_error_human(str(exc), "config_error")
        return EXIT_USAGE
    except PlanError as exc:
        if json_requested:
            _emit_json({"success": False, "error": exc.code, "message": exc.message})
        else:
            _emit_error_human(exc.message, exc.code)
        return EXIT_USAGE
    except Exception as exc:
        if json_requested:
            _emit_json({"success": False, "error": "internal_error", "message": str(exc)})
        else:
            _emit_error_human(str(exc))
        return EXIT_TRANSPORT
    except SystemExit as exc:
        return int(exc.code or 0)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

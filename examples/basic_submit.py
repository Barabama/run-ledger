#!/usr/bin/env python3
"""最小示例：用 RunService 演示「预览 → 确认 → 凭据提交」。

默认只做 dry-run 预览（不调用 sbatch，账本写入可隔离的本地 SQLite）：

    python -B examples/basic_submit.py
    python -B examples/basic_submit.py --cluster my-cluster --script job.sh --workdir /remote/work
    python -B examples/basic_submit.py --cluster my-cluster --spec examples/submit_spec.toml

只有显式加上 --yes 才会使用预览返回的 approval_digest 执行真实提交：

    python -B examples/basic_submit.py --cluster my-cluster --yes
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

if __package__ in (None, "") and str(Path(__file__).resolve().parent.parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from runledger import RunService
from runledger.service import RunServiceError

DEFAULT_DEMO_WORKDIR = "/tmp/runledger-demo"
DEFAULT_DEMO_SCRIPT = """#!/bin/bash
set -euo pipefail
echo "hello from RunLedger" > hello.txt
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="预览（默认）或凭 approval_digest 提交（--yes）一个 Slurm 作业计划。"
    )
    parser.add_argument(
        "--cluster",
        help="目标集群名（对应配置中的 [clusters.<name>]；未指定时使用配置里的 default）",
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--script", help="本地 Slurm 脚本路径（未指定则使用内置演示脚本）")
    source.add_argument("--spec", help="TOML 提交规格路径（例如 examples/submit_spec.toml）")
    parser.add_argument(
        "--workdir",
        help="远端工作目录（绝对 POSIX 路径；使用内置脚本时默认 /tmp/runledger-demo）",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="明确确认执行真实提交（使用本次预览生成的 approval_digest）",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    svc = RunService()

    preview_kwargs: dict = {}
    try:
        # 优先使用 --cluster，其次使用配置中的 default；多集群未设 default 时要求显式指定，避免误投。
        cluster_name = args.cluster or svc.config().get_cluster(None, require_explicit=True).name
        preview_kwargs["cluster"] = cluster_name
    except Exception as exc:
        print(f"集群配置解析失败: {exc}", file=sys.stderr)
        return 4

    try:
        if args.spec:
            preview_kwargs["spec_file"] = args.spec
        else:
            if args.script:
                with open(args.script, encoding="utf-8") as fh:
                    preview_kwargs["job_script"] = fh.read()
            else:
                preview_kwargs["job_script"] = DEFAULT_DEMO_SCRIPT
            workdir = args.workdir or (None if args.script else DEFAULT_DEMO_WORKDIR)
            if workdir is not None:
                preview_kwargs["workdir"] = workdir

        preview = svc.preview_submit(**preview_kwargs)
    except (RunServiceError, OSError) as exc:
        print(f"预览失败: {exc}", file=sys.stderr)
        return exc.exit_code() if isinstance(exc, RunServiceError) else 1

    plan = preview["plan"]
    print(f"cluster            = {plan['cluster']} (mode={plan['mode']})")
    print(f"workdir            = {plan['workdir']}")
    print(f"identity_scope     = {plan['identity_scope']}")
    print(f"intent_key         = {plan['intent_key']}")
    print(f"plan_hash          = {preview['plan_hash']}")
    print(f"script_sha256      = {plan['script_sha256']}")
    print(f"approval_digest    = {preview['approval_digest']}")
    print(f"TTL (seconds)      = {preview['preview']['expires_in_sec']}")
    print("guarantees:")
    for key, value in preview["guarantees"].items():
        print(f"  {key}: {value}")

    if not args.yes:
        print("\nDry-run 预览完成，未提交任何作业。确认无误后加 --yes 重新执行以凭 digest 提交。")
        return 0

    try:
        result = svc.submit(
            approval_digest=preview["approval_digest"],
            cluster=plan["cluster"],
        )
    except RunServiceError as exc:
        print(f"提交失败: {exc}", file=sys.stderr)
        return exc.exit_code()

    print(f"\nsubmit outcome     = {result['outcome']} (success={result['success']})")
    print(f"attempt_id         = {result['attempt_id']}")
    print(f"job_id             = {result['job_id']}")
    print(f"state              = {result['state']}")
    print(f"message            = {result['message']}")
    return 0 if result["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

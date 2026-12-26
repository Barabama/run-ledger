"""作业端 started/exited 回执脚本生成与回执校验（纯标准库，无科学软件耦合）。

设计要点：
- 回执逻辑在 **预览编译阶段** 就写入最终提交脚本，``attempt_id`` 通过运行时
  ``sbatch --export=ALL,RL_ATTEMPT_ID=...,RL_ATTEMPT_TOKEN=...`` 注入。
  因此 ``preview`` 展示的脚本与 ``submit`` 交给 ``sbatch`` 的脚本 **字节完全一致**。
- 用户脚本 body 在子 shell 中执行，捕获其真实退出码；外层 ``trap EXIT``
  不会被用户脚本内的 ``trap`` 或 ``set -e`` 覆盖。
- 回执只补充执行证据，绝不覆盖 Slurm 状态；``exit_code == 0`` 也不直接等于产物验收通过。
"""

from __future__ import annotations

import json
import re
import shlex
from pathlib import PurePosixPath
from typing import Any, Optional


_JOB_ID_RE = re.compile(r"^[0-9]+$")


def split_script(script: str) -> tuple[list[str], list[str]]:
    """把完整脚本拆成 ``(sbatch_directives, body_lines)``。

    - 去除 shebang 行；
    - 收集所有 ``#SBATCH`` / ``#SLURM`` 行（只允许出现在首个非注释非空命令之前）；
    - 其余内容作为 body 原样保留。
    """
    if not isinstance(script, str) or not script.strip():
        raise ValueError("job script 不能为空")
    normalized = script.replace("\r\n", "\n").replace("\r", "\n")
    if "\x00" in normalized:
        raise ValueError("job script 不能包含 NUL 字节")
    lines = normalized.split("\n")
    directives: list[str] = []
    body: list[str] = []
    body_started = False
    for idx, line in enumerate(lines):
        if idx == 0 and line.startswith("#!"):
            continue
        stripped = line.strip()
        if not body_started and (stripped.startswith("#SBATCH") or stripped.startswith("#SLURM")):
            if stripped.startswith("#SBATCH"):
                directives.append(line)
            continue
        if stripped and not stripped.startswith("#"):
            body_started = True
        body.append(line)

    # 去掉 body 尾部多余空行，保持输出整洁稳定
    while body and not body[-1].strip():
        body.pop()
    if not body:
        raise ValueError("job script 缺少可执行命令主体（body）")
    return directives, body


def parse_sbatch_directives(directives: list[str]) -> dict[str, str]:
    """提取 ``#SBATCH --key=value`` 或 ``#SBATCH --key value`` 为字典（重复键报错）。"""
    result: dict[str, str] = {}
    for line in directives:
        payload = line.strip()[len("#SBATCH"):].strip()
        tokens = shlex.split(payload)
        idx = 0
        while idx < len(tokens):
            tok = tokens[idx]
            if tok.startswith("--"):
                body = tok[2:]
                if "=" in body:
                    key, value = body.split("=", 1)
                else:
                    key = body
                    if idx + 1 >= len(tokens) or tokens[idx + 1].startswith("-"):
                        value = ""
                    else:
                        idx += 1
                        value = tokens[idx]
            elif tok.startswith("-") and len(tok) > 1:
                key = tok[1:]
                if idx + 1 < len(tokens) and not tokens[idx + 1].startswith("-"):
                    idx += 1
                    value = tokens[idx]
                else:
                    value = ""
            else:
                raise ValueError(f"无法解析的 #SBATCH 指令片段: {tok!r}")
            if key in result:
                raise ValueError(f"脚本中 #SBATCH 选项 --{key} 重复声明")
            result[key] = value
            idx += 1
    return result


def receipt_dir(workdir: str, attempt_id: str) -> str:
    return posixpath_join(workdir, ".runledger", attempt_id)


def posixpath_join(*parts: str) -> str:
    return str(PurePosixPath(*parts))


def build_receipt_block(workdir: str) -> str:
    """生成注入到外层 wrapper 的回执采集代码。"""
    base_dir = posixpath_join(workdir, ".runledger")
    quoted_base = shlex.quote(base_dir)
    return f"""_RL_BASE_DIR={quoted_base}
_rl_write_receipt() {{
    _rl_kind="$1"
    _rl_code="${{2:-}}"
    _rl_id="${{RL_ATTEMPT_ID:-unknown}}"
    case "$_rl_id" in *[!A-Za-z0-9_-]*|"") _rl_id="unknown" ;; esac
    _rl_dir="$_RL_BASE_DIR/$_rl_id"
    if mkdir -p "$_rl_dir" 2>/dev/null; then
        _rl_tmp="$_rl_dir/.receipt.$_rl_kind.$$.tmp"
        if [ "$_rl_kind" = "exited" ]; then
            printf '{{"event_type":"exited","attempt_id":"%s","slurm_job_id":"%s","exit_code":%s,"timestamp":"%s"}}\\n' \\
                "$_rl_id" "${{SLURM_JOB_ID:-}}" "${{_rl_code:-1}}" "$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null)" > "$_rl_tmp" 2>/dev/null
        else
            printf '{{"event_type":"started","attempt_id":"%s","slurm_job_id":"%s","timestamp":"%s"}}\\n' \\
                "$_rl_id" "${{SLURM_JOB_ID:-}}" "$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null)" > "$_rl_tmp" 2>/dev/null
        fi
        mv -f "$_rl_tmp" "$_rl_dir/receipt.${{_rl_kind}}.json" 2>/dev/null || rm -f "$_rl_tmp" 2>/dev/null
    fi
}}
_rl_on_exit() {{
    _rl_rc=$?
    _rl_write_receipt exited "$_rl_rc"
    trap - EXIT
    exit "$_rl_rc"
}}
trap _rl_on_exit EXIT
_rl_write_receipt started"""


def wrap_script(script: str, workdir: str) -> str:
    """把用户完整脚本包装为带回执采集的最终提交脚本。

    保留用户全部 ``#SBATCH`` 指令；确保存在 ``--chdir=<workdir>``（若用户已声明
    且与 ``workdir`` 不一致则在编译期拒绝，不在此静默覆盖）。
    """
    directives, body = split_script(script)
    opts = parse_sbatch_directives(directives)
    if "chdir" in opts and opts["chdir"] and opts["chdir"] != workdir:
        raise ValueError(
            f"脚本 #SBATCH --chdir={opts['chdir']} 与 workdir={workdir} 冲突"
        )
    has_chdir = "chdir" in opts and bool(opts["chdir"])
    final_directives = list(directives)
    if not has_chdir:
        final_directives.append(f"#SBATCH --chdir={shlex.quote(workdir)}")

    receipt_block = build_receipt_block(workdir)
    body_text = "\n".join(body)
    parts = [
        "#!/bin/bash",
        *final_directives,
        "",
        receipt_block,
        "",
        "(",
        body_text,
        ")",
        "_rl_rc=$?",
        "exit $_rl_rc",
        "",
    ]
    return "\n".join(parts)


def validate_receipt_payload(
    payload: Any,
    *,
    expected_event: str,
    expected_attempt_id: str,
) -> Optional[dict[str, Any]]:
    """严格校验远端/本地读到的 receipt JSON，不合格返回 ``None``。"""
    if not isinstance(payload, dict):
        return None
    if payload.get("event_type") != expected_event:
        return None
    job_id = payload.get("slurm_job_id")
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        return None
    attempt_id = payload.get("attempt_id")
    if attempt_id is not None and str(attempt_id) != str(expected_attempt_id):
        return None
    result: dict[str, Any] = {
        "event_type": expected_event,
        "slurm_job_id": job_id,
        "attempt_id": str(expected_attempt_id),
        "timestamp": payload.get("timestamp"),
    }
    if expected_event == "exited":
        exit_code = payload.get("exit_code")
        if isinstance(exit_code, bool) or not isinstance(exit_code, int):
            return None
        result["exit_code"] = exit_code
    return result

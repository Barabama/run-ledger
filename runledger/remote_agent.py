"""远端零安装一次性执行器（纯 Python 3.11+ 标准库，自包含）。

客户端无需在集群上预先安装 ``runledger`` 包。每次请求时，客户端通过 SSH 执行::

    ssh <target> python3 -c <base64_python_source> <base64_json_request>

本模块源码经 gzip+base64 编码传给远端 ``python3 -c`` 自解压执行，或在已安装
``runledger`` 的环境直接 ``python3 -m runledger.remote_agent <base64_json>``。

它不做 Intent 级跨作业判断（那属于客户端 ``RunService`` 与本机 SQLite 账本），
只在远端以 ``fcntl.flock`` 保证 **同一 attempt token 的原子认领与最多一次 sbatch**，
并负责采集 ``squeue`` / 作业回执 / 可选 ``sacct`` 证据。
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

try:
    import fcntl  # type: ignore
except ImportError:  # pragma: no cover - Windows 客户端仅序列化源码，不在本机执行远端锁
    fcntl = None  # type: ignore

SQUEUE_FORMAT = "%i|%T|%P|%j|%u|%k|%V|%S|%e|%r"
SQUEUE_KEYS = (
    "job_id", "slurm_state", "partition", "name", "user",
    "comment", "submit_time", "start_time", "end_time", "reason",
)

SLURM_TO_ATTEMPT = {
    "PENDING": "QUEUED",
    "CONFIGURING": "QUEUED",
    "REQUEUED": "QUEUED",
    "REQUEUE_HOLD": "QUEUED",
    "RESV_DEL_HOLD": "QUEUED",
    "RUNNING": "RUNNING",
    "SUSPENDED": "RUNNING",
    "RESIZING": "RUNNING",
    "STAGE_OUT": "RUNNING",
    "SIGNALING": "RUNNING",
    "COMPLETING": "RUNNING",
    "COMPLETED": "COMPLETED_UNVALIDATED",
    "FAILED": "FAILED",
    "TIMEOUT": "TIMEOUT",
    "NODE_FAIL": "NODE_FAIL",
    "CANCELLED": "CANCELLED",
    "CANCELLED+": "CANCELLED",
    "OUT_OF_MEMORY": "FAILED",
    "BOOT_FAIL": "NODE_FAIL",
    "PREEMPTED": "FAILED",
    "DEADLINE": "TIMEOUT",
}

ACTIVE_SLURM_STATES = {
    "PENDING", "RUNNING", "CONFIGURING", "COMPLETING", "SUSPENDED",
    "REQUEUED", "RESIZING", "STAGE_OUT",
    "REQUEUE_HOLD", "RESV_DEL_HOLD", "SIGNALING",
}

_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_JOB_ID_RE = re.compile(r"^[0-9]+$")
_DIGEST32_RE = re.compile(r"^[0-9a-f]{32}$")


def _utc_now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


def _run_cmd(cmd: List[str], timeout: float) -> subprocess.CompletedProcess:
    # Python 3.6 兼容写法（部分 HPC 如 CentOS 7 默认 python3 为 3.6）：不使用 capture_output=/text=
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    out = proc.stdout.decode("utf-8", errors="replace") if isinstance(proc.stdout, bytes) else (proc.stdout or "")
    err = proc.stderr.decode("utf-8", errors="replace") if isinstance(proc.stderr, bytes) else (proc.stderr or "")
    return subprocess.CompletedProcess(cmd, proc.returncode, out, err)


def _parse_squeue(stdout: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for line in (stdout or "").splitlines():
        if not line.strip():
            continue
        parts = line.split("|")
        if len(parts) < 6:
            continue
        if len(parts) >= 10:
            head = parts[:5]
            comment = "|".join(parts[5:-4])
            tail = parts[-4:]
        else:
            head = parts[:5]
            comment = parts[5]
            tail = parts[6:] if len(parts) >= 9 else [""] * (9 - len(parts))
        row = dict(zip(SQUEUE_KEYS[:5], head))
        row["comment"] = None if comment in ("", "N/A", "(null)") else comment
        row.update(dict(zip(SQUEUE_KEYS[6:], tail)))
        for key in ("submit_time", "start_time", "end_time"):
            if row.get(key) in ("", "N/A", "(null)", "Unknown"):
                row[key] = None
        if row.get("reason") in ("", "None", "N/A"):
            row["reason"] = None
        rows.append(row)
    return rows


def _sacct_available() -> bool:
    if shutil.which("sacct") is None:
        return False
    try:
        res = _run_cmd(
            ["sacct", "--noheader", "--parsable2", "--format=JobID", "--starttime=now-1minutes"],
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    combined = f"{res.stdout or ''}\n{res.stderr or ''}".lower()
    if "accounting storage is disabled" in combined:
        return False
    return res.returncode == 0


def _sacct_job(job_id: str) -> Dict[str, Any]:
    if not _sacct_available():
        return {"available": False, "found": False}
    try:
        res = _run_cmd(
            ["sacct", "--noheader", "--parsable2", "--format=JobID,State,ExitCode,Start,End,Elapsed", "--jobs", job_id],
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"available": True, "found": False, "error": str(exc)}
    if res.returncode != 0:
        return {"available": True, "found": False, "error": (res.stderr or "").strip()[-300:]}
    for line in (res.stdout or "").splitlines():
        parts = line.split("|")
        if not parts or "." in parts[0].strip():
            continue
        raw_state = parts[1].strip().split(" ")[0].upper() if len(parts) > 1 else ""
        exit_raw = parts[2].strip().split(":")[0] if len(parts) > 2 else ""
        exit_code = int(exit_raw) if exit_raw.lstrip("-").isdigit() else None
        return {
            "available": True,
            "found": True,
            "slurm_state": raw_state,
            "state": SLURM_TO_ATTEMPT.get(raw_state, "NEEDS_RECONCILE"),
            "exit_code": exit_code,
            "start": parts[3].strip() if len(parts) > 3 and parts[3].strip() not in ("N/A", "Unknown") else None,
            "end": parts[4].strip() if len(parts) > 4 and parts[4].strip() not in ("N/A", "Unknown") else None,
        }
    return {"available": True, "found": False}


def _safe_workdir(workdir: Any) -> Path:
    if not isinstance(workdir, str) or not workdir.strip():
        raise ValueError("workdir 必须是非空绝对路径")
    p = Path(workdir)
    if not p.is_absolute() or "\x00" in str(p):
        raise ValueError(f"workdir 必须是绝对路径: {workdir!r}")
    return p


def _read_json_strict(path: Path) -> Optional[dict]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeError):
        return None
    return data if isinstance(data, dict) else None


def _atomic_write_json(path: Path, data: dict, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, tmp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


@contextlib.contextmanager
def _token_lock(workdir: Path, token: str):
    lock_dir = workdir / ".runledger" / "claims"
    lock_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_path = lock_dir / f"{token}.lock"
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield lock_dir / f"{token}.json"
    finally:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _read_receipts(workdir: Path, attempt_id: str) -> Dict[str, Optional[dict]]:
    rdir = workdir / ".runledger" / attempt_id
    exited = _read_json_strict(rdir / "receipt.exited.json")
    started = _read_json_strict(rdir / "receipt.started.json")
    valid_exited = None
    valid_started = None
    if exited and exited.get("event_type") == "exited" and exited.get("slurm_job_id") is not None:
        jid = str(exited["slurm_job_id"])
        ec = exited.get("exit_code")
        if _JOB_ID_RE.match(jid) and isinstance(ec, int) and not isinstance(ec, bool):
            valid_exited = {"event_type": "exited", "slurm_job_id": jid, "exit_code": ec, "timestamp": exited.get("timestamp")}
    if started and started.get("event_type") == "started" and started.get("slurm_job_id") is not None:
        jid = str(started["slurm_job_id"])
        if _JOB_ID_RE.match(jid):
            valid_started = {"event_type": "started", "slurm_job_id": jid, "timestamp": started.get("timestamp")}
    return {"exited": valid_exited, "started": valid_started}


def _do_ping(req: Mapping[str, Any]) -> dict:
    sbatch_path = shutil.which("sbatch")
    squeue_path = shutil.which("squeue")
    return {
        "success": True,
        "pong": True,
        "transport": "ssh-remote-agent",
        "version": 1,
        "hostname": os.uname().nodename if hasattr(os, "uname") else "",
        "python_version": sys.version.split()[0],
        "uid": os.getuid() if hasattr(os, "getuid") else None,
        "user": os.environ.get("USER") or "",
        "sbatch_present": sbatch_path is not None,
        "squeue_present": squeue_path is not None,
        "sbatch_path": sbatch_path,
        "sacct_available": _sacct_available(),
        "observed_at": _utc_now(),
    }


def _build_export_arg(export_vars: Mapping[str, Any], script_opts_export: Optional[str] = None) -> str:
    clean = {}
    for k, v in export_vars.items():
        ks, vs = str(k), str(v)
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ks):
            raise ValueError(f"非法的环境变量名: {ks!r}")
        if "," in vs or "\n" in vs or "\r" in vs or "\x00" in vs:
            raise ValueError(f"环境变量 {ks} 的值含逗号/换行，无法安全放入 --export")
        clean[ks] = vs
    base = script_opts_export.strip() if script_opts_export else "ALL"
    if not base:
        base = "NONE"
    # Slurm 的 NIL 是 NONE 的旧别名；规范为 NONE,VAR=val 避免不同版本对 NIL 后缀兼容不一
    if base.upper() in ("NONE", "NIL"):
        # 手册明确：不指定 NONE/ALL 前缀时，仅导出显式列出的变量及 Slurm 内部变量，
        # 既保证 RL_ATTEMPT_ID 100% 注入（回执一定能定位 attempt），又避免 NONE 触发 --get-user-env 副作用。
        base = ""
    extra = ",".join(f"{k}={v}" for k, v in clean.items())
    if base and extra:
        return f"{base},{extra}"
    return base or extra


def _do_submit(req: Mapping[str, Any]) -> dict:
    token = str(req.get("token") or "").strip()
    if not _UUID_RE.match(token):
        return {"success": False, "error": "token 必须是 UUID", "error_kind": "rejected", "state": "REJECTED"}
    attempt_id = str(req.get("attempt_id") or "").strip()
    if not _UUID_RE.match(attempt_id):
        return {"success": False, "error": "attempt_id 必须是 UUID", "error_kind": "rejected", "state": "REJECTED"}
    script = req.get("script")
    if not isinstance(script, str) or not script.strip():
        return {"success": False, "error": "script 不能为空", "error_kind": "rejected", "state": "REJECTED"}
    try:
        workdir = _safe_workdir(req.get("workdir"))
    except ValueError as exc:
        return {"success": False, "error": str(exc), "error_kind": "rejected", "state": "REJECTED"}

    # workdir 预检：不存在或不可写时确定没有提交 sbatch → REJECTED
    if not workdir.is_dir():
        return {
            "success": False,
            "error": f"远端工作目录不存在: {workdir}（RunLedger 不会擅自创建你的业务目录）",
            "error_kind": "rejected",
            "state": "REJECTED",
            "stage": "preflight",
        }
    if not os.access(str(workdir), os.W_OK | os.X_OK):
        return {
            "success": False,
            "error": f"远端工作目录不可写: {workdir}",
            "error_kind": "rejected",
            "state": "REJECTED",
            "stage": "preflight",
        }

    sbatch_bin = shutil.which("sbatch")
    if not sbatch_bin:
        return {
            "success": False,
            "error": "远端 PATH 中找不到 sbatch 命令",
            "error_kind": "rejected",
            "state": "REJECTED",
            "stage": "preflight",
        }

    script_path = workdir / ".runledger" / "scripts" / f"{attempt_id}.slurm"
    export_vars = req.get("export_vars") or {}

    try:
        with _token_lock(workdir, token) as claim_path:
            if claim_path.exists():
                existing = _read_json_strict(claim_path)
                if not isinstance(existing, dict) or existing.get("token") != token:
                    # 远端防重账本损坏/半写入：fail closed，绝不当作“从未提交”覆盖并二次 sbatch
                    return {
                        "success": False,
                        "duplicate": True,
                        "error": f"远端 token 认领账本损坏或不可读 ({claim_path})，为防重复提交拒绝再次 sbatch，请人工核查远端文件与队列",
                        "error_kind": "unknown",
                        "attempt_id": attempt_id,
                        "job_id": None,
                        "state": "SUBMISSION_UNKNOWN",
                        "stage": "claim_guard",
                    }
            else:
                existing = None
            if existing is not None:
                state = existing.get("state")
                if state in ("QUEUED", "RUNNING", "COMPLETED_UNVALIDATED"):
                    return {
                        "success": True,
                        "duplicate": True,
                        "job_id": existing.get("job_id"),
                        "attempt_id": existing.get("attempt_id"),
                        "state": state,
                        "message": "远端 claim 账本已存在该 token 的已接受提交，未重复 sbatch",
                        "script_path": existing.get("script_path"),
                    }
                if state == "REJECTED":
                    return {
                        "success": True,
                        "duplicate": True,
                        "job_id": None,
                        "attempt_id": existing.get("attempt_id"),
                        "state": "REJECTED",
                        "error_kind": "rejected",
                        "message": existing.get("message") or "该 token 上次已被调度器明确拒绝，未重复 sbatch",
                        "error": existing.get("message") or "REJECTED",
                    }
                # SUBMISSION_PENDING / SUBMISSION_UNKNOWN：上次已开始但结果未落盘，绝不盲目重跑
                return {
                    "success": False,
                    "duplicate": True,
                    "error": "远端发现同 token 的未决提交记录，禁止重跑 sbatch，请先对账",
                    "error_kind": "unknown",
                    "attempt_id": existing.get("attempt_id", attempt_id),
                    "job_id": existing.get("job_id"),
                    "state": "SUBMISSION_UNKNOWN",
                    "stage": "claim_guard",
                }

            claim = {
                "token": token,
                "attempt_id": attempt_id,
                "workdir": str(workdir),
                "state": "SUBMISSION_PENDING",
                "job_id": None,
                "script_path": str(script_path),
                "created_at": _utc_now(),
                "updated_at": _utc_now(),
            }
            _atomic_write_json(claim_path, claim)

            try:
                script_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                with open(script_path, "w", encoding="utf-8", newline="\n") as fh:
                    fh.write(script)
                    if not script.endswith("\n"):
                        fh.write("\n")
                os.chmod(script_path, 0o700)
            except OSError as exc:
                claim["state"] = "REJECTED"
                claim["message"] = f"写入远端脚本失败: {exc}"
                claim["updated_at"] = _utc_now()
                _atomic_write_json(claim_path, claim)
                return {
                    "success": False, "error": claim["message"], "error_kind": "rejected",
                    "state": "REJECTED", "attempt_id": attempt_id, "stage": "write_script",
                }

            # 先注入 RL_ATTEMPT_ID，再由用户脚本的 #SBATCH --export 语义决定其余环境继承方式
            merged_exports = {"RL_ATTEMPT_ID": attempt_id, **dict(export_vars)}
            # 若脚本自身声明了 --export，以其前缀为基础（例如 NIL / ALL）；命令行 --export 与脚本一致
            export_base = req.get("export_base") or "ALL"
            export_arg = _build_export_arg(merged_exports, script_opts_export=str(export_base))
            cmd = [sbatch_bin, "--parsable", "--comment", f"rl:{token}", "--export", export_arg, str(script_path)]
            timeout_sec = float(req.get("timeout_sec") or 120)
            try:
                proc = _run_cmd(cmd, timeout=timeout_sec)
            except subprocess.TimeoutExpired:
                claim.update(state="SUBMISSION_UNKNOWN", message=f"sbatch 超时 ({timeout_sec}s)，结果未知", updated_at=_utc_now())
                _atomic_write_json(claim_path, claim)
                return {
                    "success": False, "error": claim["message"], "error_kind": "unknown",
                    "state": "SUBMISSION_UNKNOWN", "attempt_id": attempt_id, "job_id": None, "script_path": str(script_path),
                }
            except OSError as exc:
                claim.update(state="SUBMISSION_UNKNOWN", message=f"无法启动 sbatch: {exc}", updated_at=_utc_now())
                _atomic_write_json(claim_path, claim)
                return {
                    "success": False, "error": claim["message"], "error_kind": "unknown",
                    "state": "SUBMISSION_UNKNOWN", "attempt_id": attempt_id, "job_id": None, "script_path": str(script_path),
                }

            stdout = (proc.stdout or "").strip()
            stderr = (proc.stderr or "").strip()
            if proc.returncode == 0:
                job_id = stdout.split(";", 1)[0].strip()
                if _JOB_ID_RE.match(job_id):
                    claim.update(state="QUEUED", job_id=job_id, message="提交成功", updated_at=_utc_now())
                    _atomic_write_json(claim_path, claim)
                    return {
                        "success": True, "job_id": job_id, "attempt_id": attempt_id,
                        "state": "QUEUED", "script_path": str(script_path), "message": "提交成功",
                    }
                claim.update(state="SUBMISSION_UNKNOWN", message=f"sbatch 退出码 0 但输出无法解析: {stdout!r}", updated_at=_utc_now())
                _atomic_write_json(claim_path, claim)
                return {
                    "success": False, "error": claim["message"], "error_kind": "unknown",
                    "state": "SUBMISSION_UNKNOWN", "attempt_id": attempt_id, "job_id": None, "script_path": str(script_path),
                }

            if proc.returncode > 0:
                detail = (stderr or stdout or f"exit {proc.returncode}")[-1500:]
                claim.update(state="REJECTED", message=f"sbatch 明确拒绝: {detail}", updated_at=_utc_now())
                _atomic_write_json(claim_path, claim)
                return {
                    "success": False, "error": claim["message"], "error_kind": "rejected",
                    "state": "REJECTED", "attempt_id": attempt_id, "job_id": None,
                    "script_path": str(script_path), "returncode": proc.returncode, "stage": "sbatch",
                }

            detail = f"sbatch 被信号终止 (returncode={proc.returncode}): {stderr or stdout}"
            claim.update(state="SUBMISSION_UNKNOWN", message=detail, updated_at=_utc_now())
            _atomic_write_json(claim_path, claim)
            return {
                "success": False, "error": detail, "error_kind": "unknown",
                "state": "SUBMISSION_UNKNOWN", "attempt_id": attempt_id, "job_id": None, "script_path": str(script_path),
            }
    except Exception as exc:
        return {
            "success": False,
            "error": f"远端认领锁/存储异常（若 sbatch 已执行则结果未知）: {type(exc).__name__}: {exc}",
            "error_kind": "unknown",
            "state": "SUBMISSION_UNKNOWN",
            "attempt_id": attempt_id,
            "job_id": None,
        }


def _squeue_all(user_filter: Optional[str] = None) -> tuple[bool, List[Dict[str, Any]], str]:
    sq_bin = shutil.which("squeue")
    if not sq_bin:
        return False, [], "远端 PATH 中找不到 squeue"
    cmd = [sq_bin, "--noheader", f"--format={SQUEUE_FORMAT}"]
    if user_filter:
        cmd.extend(["--user", user_filter])
    try:
        res = _run_cmd(cmd, timeout=15)
    except subprocess.TimeoutExpired:
        return False, [], "squeue 查询超时"
    except OSError as exc:
        return False, [], f"squeue 不可用: {exc}"
    if res.returncode != 0:
        detail = (res.stderr or res.stdout or "").strip()[-1000:]
        return False, [], f"squeue 失败 (exit {res.returncode}): {detail}"
    return True, _parse_squeue(res.stdout or ""), ""


def _do_reconcile(req: Mapping[str, Any]) -> dict:
    token = str(req.get("token") or "").strip()
    if not _UUID_RE.match(token):
        return {"success": False, "error": "token 必须是 UUID"}
    workdir = _safe_workdir(req["workdir"]) if req.get("workdir") else None
    attempt_id = str(req.get("attempt_id") or "").strip() or None

    ok, rows, err = _squeue_all()
    if not ok:
        # 查询失败：明确 error_kind='query'，绝不伪装为 matched=0
        return {"success": False, "error": err, "error_kind": "query", "matched": None}

    expected_comment = f"rl:{token}"
    matches = [r for r in rows if r.get("comment") == expected_comment]
    base: Dict[str, Any] = {
        "success": True,
        "matched": len(matches),
        "job_ids": [str(j["job_id"]) for j in matches],
    }
    if len(matches) == 1:
        job = matches[0]
        slurm_state = str(job.get("slurm_state") or "").upper()
        state = SLURM_TO_ATTEMPT.get(slurm_state, "RUNNING")
        jid = str(job["job_id"])
        exit_code = None
        receipts = _read_receipts(workdir, attempt_id) if (workdir and attempt_id) else {"exited": None, "started": None}
        if state == "COMPLETED_UNVALIDATED" and receipts.get("exited") and receipts["exited"]["slurm_job_id"] == jid:
            exit_code = receipts["exited"]["exit_code"]
        base.update(
            job_id=jid, state=state, slurm_state=slurm_state, job=job,
            exit_code=exit_code, receipts=receipts, source="squeue",
            message=f"在队列中找到唯一作业 {jid} ({slurm_state})",
        )
        return base
    if len(matches) > 1:
        base.update(job_id=None, state="NEEDS_RECONCILE", source="squeue",
                    message=f"token 匹配到 {len(matches)} 个队列作业，需人工核对")
        return base

    # 队列 0 匹配：查回执与可用时的 sacct（绝不据此推断未提交）
    receipts = _read_receipts(workdir, attempt_id) if (workdir and attempt_id) else {"exited": None, "started": None}
    base["receipts"] = receipts
    exited = receipts.get("exited")
    started = receipts.get("started")

    # 若已知账本 job_id，或回执中带 job_id，可尝试 sacct
    known_job_id = req.get("job_id")
    candidate_jid = str(known_job_id) if known_job_id else (exited["slurm_job_id"] if exited else (started["slurm_job_id"] if started else None))
    sacct_res = _sacct_job(candidate_jid) if candidate_jid and _JOB_ID_RE.match(str(candidate_jid)) else {"available": False, "found": False}
    base["sacct"] = sacct_res

    if exited:
        base.update(
            job_id=exited["slurm_job_id"],
            state="FINISHED_UNVERIFIED" if exited["exit_code"] == 0 else "FAILED",
            exit_code=exited["exit_code"],
            source="exit_receipt",
            message=(
                "作业已不在实时队列中，找到匹配的退出回执（exit 0）；仍需产物验收确认结果"
                if exited["exit_code"] == 0 else
                f"作业已不在实时队列中，退出回执报告非零退出码 exit_code={exited['exit_code']}，执行失败"
            ),
        )
        return base
    if sacct_res.get("found"):
        base.update(
            job_id=candidate_jid, state=sacct_res["state"], slurm_state=sacct_res["slurm_state"],
            exit_code=sacct_res.get("exit_code"), source="sacct",
            message="通过 Slurm accounting (sacct) 确认终态",
        )
        return base
    if started:
        base.update(
            job_id=started["slurm_job_id"], state="NEEDS_RECONCILE", source="start_receipt",
            message="找到 started 回执但作业已离开队列且无退出回执；状态未决，禁止重投",
        )
        return base
    base.update(
        job_id=known_job_id if known_job_id else None,
        state="SUBMISSION_UNKNOWN", source="none",
        message="作业不在当前队列中，且无退出回执或可用 accounting 证据（可能已超 MinJobAge 或仍在提交途中）；保留未决不重投",
    )
    return base


def _do_job_status(req: Mapping[str, Any]) -> dict:
    job_id = str(req.get("job_id") or "").strip()
    if not _JOB_ID_RE.match(job_id):
        return {"success": False, "error": "job_id 必须为数字", "code": "invalid_argument"}
    ok, rows, err = _squeue_all()
    if not ok:
        return {"success": False, "error": err, "error_kind": "query"}
    found = [r for r in rows if str(r.get("job_id")) == job_id]
    if found:
        job = found[0]
        slurm_state = str(job.get("slurm_state") or "").upper()
        return {
            "success": True, "found": True, "in_queue": True, "job": job,
            "job_id": job_id, "slurm_state": slurm_state,
            "state": SLURM_TO_ATTEMPT.get(slurm_state, "RUNNING"), "source": "squeue",
        }
    sacct_res = _sacct_job(job_id)
    if sacct_res.get("found"):
        return {
            "success": True, "found": True, "in_queue": False, "job": None,
            "job_id": job_id, "slurm_state": sacct_res["slurm_state"],
            "state": sacct_res["state"], "exit_code": sacct_res.get("exit_code"), "source": "sacct",
        }
    return {
        "success": True, "found": False, "in_queue": False, "job": None,
        "job_id": job_id, "state": None, "slurm_state": "NOT_FOUND", "source": "none",
        "message": "作业不在实时队列中" + ("，accounting 中也无记录" if sacct_res.get("available") else "，且集群未提供可用 sacct 历史记账（不能推断成功/失败或未提交）"),
    }


def _do_cancel(req: Mapping[str, Any]) -> dict:
    job_id = str(req.get("job_id") or "").strip()
    if not _JOB_ID_RE.match(job_id):
        return {"success": False, "error": "job_id 必须为数字", "code": "invalid_argument"}
    ok, rows, err = _squeue_all()
    if not ok:
        return {"success": False, "error": f"取消前状态核验失败: {err}", "code": "query_failed"}
    found = [r for r in rows if str(r.get("job_id")) == job_id]
    if not found:
        return {
            "success": False, "cancel_requested": False, "confirmed": False, "job_id": job_id,
            "error": "该 job_id 不在当前实时队列中，未执行 scancel（可能已结束或 ID 错误）",
            "state": None, "code": "not_active",
        }
    slurm_state = str(found[0].get("slurm_state") or "").upper()
    if slurm_state not in ACTIVE_SLURM_STATES:
        return {
            "success": True, "cancel_requested": False, "confirmed": False, "job_id": job_id,
            "state": SLURM_TO_ATTEMPT.get(slurm_state), "message": f"作业已处于非活跃状态 {slurm_state}，无需取消",
        }
    try:
        sc_bin = shutil.which("scancel")
        if not sc_bin:
            return {"success": False, "cancel_requested": False, "confirmed": False, "job_id": job_id,
                    "error": "远端找不到 scancel", "code": "cancel_rejected"}
        res = _run_cmd([sc_bin, job_id], timeout=15)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"success": False, "cancel_requested": None, "confirmed": False, "job_id": job_id,
                "error": f"scancel 调用异常（结果未知）: {exc}", "code": "cancel_unknown"}
    if res.returncode != 0:
        return {"success": False, "cancel_requested": False, "confirmed": False, "job_id": job_id,
                "error": f"scancel 拒绝 (exit {res.returncode}): {(res.stderr or '').strip()[-500:]}", "code": "cancel_rejected"}
    # 复查（Slurm 异步取消时可能仍短暂在队列中）
    ok2, rows2, err2 = _squeue_all()
    if not ok2:
        # 复查失败绝不等同于“已离开队列”，不能误报取消成功或写入 CANCELLED 终态
        return {
            "success": False, "cancel_requested": True, "confirmed": False, "job_id": job_id,
            "error": f"scancel 已发出，但取消后队列复查失败（取消结果未确认）: {err2}",
            "code": "cancel_unknown",
        }
    still = [r for r in rows2 if str(r.get("job_id")) == job_id]
    now_state = str(still[0].get("slurm_state")).upper() if still else None
    confirmed = (now_state is None or now_state == "CANCELLED" or (now_state and now_state.startswith("CANCELLED")))
    return {
        "success": True, "cancel_requested": True, "confirmed": bool(confirmed), "job_id": job_id,
        "state": "CANCELLED" if confirmed else SLURM_TO_ATTEMPT.get(now_state, "RUNNING"),
        "slurm_state": now_state or "NOT_IN_QUEUE",
        "message": "作业已确认取消或离开队列" if confirmed else "scancel 已接受，作业正在取消中（COMPLETING/CANCELLING）",
    }


def _do_list(req: Mapping[str, Any]) -> dict:
    user_filter = req.get("user")
    # 默认查询远端当前有效用户所属队列（若远端环境 USER 可用，在客户端已默认传 user）
    if not user_filter and hasattr(os, "getuid"):
        try:
            import pwd
            user_filter = pwd.getpwuid(os.geteuid()).pw_name
        except Exception:
            user_filter = None
    ok, rows, err = _squeue_all(user_filter=user_filter)
    if not ok:
        return {"success": False, "error": err, "error_kind": "query"}
    limit = int(req.get("limit") or 100)
    if limit > 0:
        rows = rows[:limit]
    jobs = []
    for r in rows:
        comment = r.get("comment") or ""
        rl_token = comment[3:] if comment.startswith("rl:") and _UUID_RE.match(comment[3:]) else None
        jobs.append({
            "job_id": str(r["job_id"]),
            "state": SLURM_TO_ATTEMPT.get(str(r.get("slurm_state") or "").upper(), "RUNNING"),
            "slurm_state": r.get("slurm_state"),
            "name": r.get("name"),
            "partition": r.get("partition"),
            "user": r.get("user"),
            "nodes": None,
            "reason": r.get("reason"),
            "comment": comment or None,
            "start_time": r.get("start_time"),
            "end_time": r.get("end_time"),
            "submit_time": r.get("submit_time"),
            "attempt_token": rl_token,
            "managed_by_runledger": bool(rl_token),
        })
    return {"success": True, "jobs": jobs, "matched": len(jobs), "user_filter": user_filter}


def _do_artifacts(req: Mapping[str, Any]) -> dict:
    """通用产物检查：文件/目录存在、大小、可选 SHA-256 与文本正则匹配（非科学语义解析）。"""
    import fnmatch
    import hashlib

    workdir = _safe_workdir(req.get("workdir"))
    checks = req.get("checks") or []
    results: List[dict] = []
    for spec in checks:
        name = str(spec.get("name") or "")
        pattern = str(spec.get("path_pattern") or "")
        if not name or not pattern or pattern.startswith("/") or ".." in pattern.split("/"):
            results.append({
                "name": name, "path_pattern": pattern, "state": "INVALID",
                "error": "产物路径必须是相对 workdir 的安全路径", "files": [],
            })
            continue
        expected_sha = spec.get("sha256")
        must_contain = spec.get("contains")
        matches = sorted(workdir.glob(pattern))
        # 过滤隐藏在 .runledger 内部目录外的路径逃逸
        files = []
        for m in matches:
            try:
                resolved = m.resolve()
                resolved.relative_to(workdir.resolve())
            except (OSError, ValueError):
                continue
            info = {"path": str(m.relative_to(workdir)), "is_file": m.is_file(), "is_dir": m.is_dir(), "size": None}
            if m.is_file():
                try:
                    info["size"] = m.stat().st_size
                    need_content = bool(expected_sha or must_contain)
                    if need_content and (info["size"] is not None and info["size"] <= 50 * 1024 * 1024):
                        data = m.read_bytes()
                        if expected_sha and hashlib.sha256(data).hexdigest() != str(expected_sha).lower():
                            info["sha256_mismatch"] = True
                        if must_contain:
                            info["contains_match"] = must_contain in data.decode("utf-8", errors="replace")
                except OSError as exc:
                    info["error"] = str(exc)
            files.append(info)

        if not files:
            results.append({"name": name, "path_pattern": pattern, "state": "LOST", "error": f"未找到匹配 {pattern} 的产物", "files": []})
            continue
        errs = []
        for f in files:
            if f.get("error"):
                errs.append(f"{f['path']}: {f['error']}")
            elif f["is_file"] and f.get("size") == 0:
                errs.append(f"{f['path']}: 文件为空")
            elif f.get("sha256_mismatch"):
                errs.append(f"{f['path']}: SHA-256 不匹配")
            elif must_contain and f["is_file"] and not f.get("contains_match"):
                errs.append(f"{f['path']}: 未包含预期文本标记")
        if errs:
            results.append({"name": name, "path_pattern": pattern, "state": "INVALID", "error": "; ".join(errs), "files": files})
        else:
            results.append({"name": name, "path_pattern": pattern, "state": "VALID", "error": None, "files": files})
    return {"success": True, "workdir": str(workdir), "results": results}


def handle_request(request: Mapping[str, Any]) -> dict:
    if not isinstance(request, Mapping):
        return {"success": False, "error": "请求必须是 JSON 对象"}
    action = str(request.get("action") or "")
    try:
        if action == "ping":
            return _do_ping(request)
        if action == "submit":
            return _do_submit(request)
        if action == "reconcile":
            return _do_reconcile(request)
        if action == "job_status":
            return _do_job_status(request)
        if action == "cancel":
            return _do_cancel(request)
        if action == "list":
            return _do_list(request)
        if action == "artifacts":
            return _do_artifacts(request)
        return {"success": False, "error": f"未知的 remote_agent action: {action!r}"}
    except Exception as exc:
        return {"success": False, "error": f"remote_agent 内部异常: {type(exc).__name__}: {exc}"}


def _bootstrap_from_argv(argv: List[str]) -> int:
    raw = base64.b64decode(argv[1]).decode("utf-8")
    req = json.loads(raw)
    resp = handle_request(req)
    sys.stdout.write(json.dumps(resp, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()
    return 0


def _self_contained_source() -> str:
    """返回可直接传给远端 ``python3 -c`` 的自包含 Python 源码。

    请求 JSON 通过远端 stdin 传入，避免命令行长度上限。
    为兼容默认 ``python3`` 仍为 Python 3.6 的 HPC 集群（如 CentOS 7），
    抽取远端函数时移除类型注解与 ``from __future__`` 语句（仓库源码保留类型注解）。
    """
    import ast
    import copy

    raw = Path(__file__).read_text(encoding="utf-8")
    tree = ast.parse(raw)
    keep: list = []
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom, ast.FunctionDef)):
            if isinstance(node, ast.ImportFrom) and node.module == "__future__":
                continue
            node_copy = copy.deepcopy(node)
            if isinstance(node_copy, ast.FunctionDef):
                node_copy.returns = None
                node_copy.type_comment = None
                for a in list(node_copy.args.args) + list(node_copy.args.kwonlyargs):
                    a.annotation = None
                if node_copy.args.vararg is not None:
                    node_copy.args.vararg.annotation = None
                if node_copy.args.kwarg is not None:
                    node_copy.args.kwarg.annotation = None
            keep.append(node_copy)
        elif isinstance(node, ast.Assign):
            # 仅保留普通常量赋值，跳过 _BOOTSTRAP_TEMPLATE 等自引用串
            if isinstance(node.targets[0], ast.Name) and node.targets[0].id in (
                "SQUEUE_FORMAT", "SQUEUE_KEYS", "SLURM_TO_ATTEMPT", "ACTIVE_SLURM_STATES",
                "_UUID_RE", "_JOB_ID_RE", "_DIGEST32_RE",
            ):
                keep.append(node)
        elif isinstance(node, ast.Try):
            keep.append(node)
    module = ast.Module(body=keep, type_ignores=[])
    ast.fix_missing_locations(module)
    source = ast.unparse(module)
    source += '''
if __name__ == "__main__":
    _req = json.loads(sys.stdin.read())
    sys.stdout.write(json.dumps(handle_request(_req), ensure_ascii=False, separators=(",", ":")) + "\\n")
'''
    return source


_BOOTSTRAP_TEMPLATE = (
    "import sys,zlib,base64;"
    "exec(zlib.decompress(base64.b64decode('{b64}')).decode('utf-8'),{{'__name__':'__main__'}})"
)


def remote_command_prefix() -> str:
    """生成调用已缓存远端 agent 的短命令（保留给兼容调用方）。

    新代码请用 :func:`remote_agent_installer` 通过 SSH stdin 安装一次内容寻址的
    ``~/.cache/runledger/rl_agent_<sha>.py``，之后每次只执行 ``python3 <path>``，
    避免任何命令行长度上限。
    """
    import hashlib

    source = _self_contained_source()
    sha = hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]
    return f"python3 $HOME/.cache/runledger/rl_agent_{sha}.py"


def remote_agent_installer() -> tuple[str, str, str]:
    """返回 ``(安装命令, agent 执行命令, 版本 sha)``。

    - 安装命令通过远端 shell 执行，自包含 agent 源码经 stdin 原子写入
      ``~/.cache/runledger/rl_agent_<sha>.py``（0700），无需在远端安装 runledger 包。
    - ``run_agent_<sha>.sh`` 解释器选择脚本也由 :func:`remote_agent_shell_wrapper` 生成并
      在安装阶段写入远端缓存；``exec_cmd`` 本身不含双引号、圆括号、竖线或重定向符，
      保证 Windows ``cmd.exe``（含 ``.cmd`` 包装脚本 ``%*`` 传参）与 ssh 多层转义下零失真。
    - 解释器选择器在远端本地脚本内运行：优先 ``python3``，若版本 <3.6 或不存在则回退到
      ``python3.12``/``3.11``/``3.10``/``3.9``/``3.8``/标准路径，最后尝试 module load python/3。
    """
    import hashlib

    source = _self_contained_source()
    sha = hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]
    install_cmd = (
        "umask 077; set -eu; "
        'd="$HOME/.cache/runledger"; mkdir -p "$d"; '
        f'f="$d/rl_agent_{sha}.py"; t="$d/.rl_agent_{sha}.$$.tmp"; '
        'trap \'rm -f "$t"\' EXIT; '
        'cat > "$t"; chmod 700 "$t"; mv -f "$t" "$f"; trap - EXIT'
    )
    # bash -l 以登录 shell 执行远端本地包装脚本：既加载 /etc/profile（module 函数与 PATH），
    # 又保持命令行零双引号、零圆括号、零竖线，跨平台 ssh 与 Windows cmd.exe (%*) 零转义风险。
    exec_cmd = f"bash -l ~/.cache/runledger/run_agent_{sha}.sh"
    return install_cmd, exec_cmd, sha


def remote_agent_wrapper_installer() -> tuple[str, str]:
    """返回 ``(安装包装脚本命令, 包装脚本内容)``：写入远端 ``run_agent_<sha>.sh``。"""
    import hashlib

    sha = hashlib.sha256(_self_contained_source().encode("utf-8")).hexdigest()[:16]
    install_cmd = (
        "umask 077; set -eu; "
        'd="$HOME/.cache/runledger"; mkdir -p "$d"; '
        f'f="$d/run_agent_{sha}.sh"; t="$d/.run_agent_{sha}.$$.tmp"; '
        'trap \'rm -f "$t"\' EXIT; '
        'cat > "$t"; chmod 700 "$t"; mv -f "$t" "$f"; trap - EXIT'
    )
    script = (
        "#!/bin/bash\n"
        "[ -f /etc/profile ] && . /etc/profile >/dev/null 2>&1 < /dev/null || true\n"
        f'AGENT="$HOME/.cache/runledger/rl_agent_{sha}.py"\n'
        'PYBIN=""\n'
        "for c in python3 python3.13 python3.12 python3.11 python3.10 python3.9 python3.8 /usr/local/bin/python3 /usr/bin/python3; do\n"
        '  if command -v "$c" >/dev/null 2>&1; then\n'
        '    cand=$(command -v "$c")\n'
        '    if "$cand" -c "import sys; sys.exit(0 if sys.version_info >= (3,6) else 1)" >/dev/null 2>&1 < /dev/null; then PYBIN="$cand"; break; fi\n'
        "  fi\n"
        "done\n"
        'if [ -z "$PYBIN" ] && command -v module >/dev/null 2>&1; then\n'
        "  mname=$(module -t avail python/3 </dev/null 2>&1 | awk '/python\\/3/ {print}' | sort -V | tail -n 1)\n"
        '  if [ -n "$mname" ] && module load "$mname" >/dev/null 2>&1 < /dev/null; then\n'
        '    if command -v python3 >/dev/null 2>&1; then PYBIN=$(command -v python3); fi\n'
        "  fi\n"
        "fi\n"
        'if [ -z "$PYBIN" ]; then echo "no Python>=3.6 interpreter available on $(hostname)" >&2; exit 127; fi\n'
        'exec "$PYBIN" "$AGENT"\n'
    )
    return install_cmd, script


def shlex_quote(value: str) -> str:
    import shlex

    return shlex.quote(value)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.stderr.write("Usage: python3 -m runledger.remote_agent <base64_json_request>\n")
        sys.exit(2)
    raise SystemExit(_bootstrap_from_argv(sys.argv))

"""
Run Ledger Helper: 429pro 上的单次 JSON RPC 服务.

由 SSH 调用::

    ssh <429pro> "python3 -m runledger.helper"

从 stdin 读**一个** JSON 对象，向 stdout 写**一个** JSON 对象，日志写 stderr
（绝不污染 JSON 通道）。

请求
----
新式（``SSHBackend`` 使用）::

    {"action": "submit",    "token": "<uuid>", "script": "<脚本内容>",
     "ledger_path": "..."}
    {"action": "reconcile", "token": "<uuid>"}
    {"action": "squeue",    "token": "<uuid>"}   # token 可省略 = 全部作业
    {"action": "state",     "attempt_id": "<uuid>"}
    {"action": "cancel",    "job_id": "1234"}
    {"action": "ping"}

旧式（保持兼容）::

    {"command": "sbatch", "params": {"script_path": "...", "attempt_token": "..."}}

响应
----
扁平结构，同时保留 ``result`` 供旧客户端读取::

    {"success": true, "job_id": "1234", "attempt_id": "...",
     "state": "QUEUED", "matched": 0, "jobs": [], "message": "...",
     "result": {...}}

失败::

    {"success": false, "error": "...", "error_kind": "rejected"|"unknown",
     "attempt_id": "...", "state": "REJECTED"|"SUBMISSION_UNKNOWN"}

重复提交语义（关键）
--------------------
``submit`` 在调用 ``sbatch`` **之前**先把 token -> attempt 认领写入账本并
fsync。若同一 token 再次到达（客户端超时重试、SSH 断线重连），helper 只返回
已记录的结果/``SUBMISSION_UNKNOWN``，**绝不再次运行 sbatch**。这样即使客户端
崩溃也不会产生重复作业。

账本
----
默认 ``~/.runledger/helper_ledger.json``（可用 ``RUNLEDGER_HELPER_LEDGER``
覆盖），以 ``<path>.lock`` 上的 POSIX ``fcntl.flock`` 保护读改写临界区，
写入采用临时文件 + ``os.replace`` 原子替换。

注意：本 helper 账本是**提交幂等账本**（token -> claim/outcome），用于在
``sbatch`` 之前抢占 token，防止客户端超时重试导致重复作业；它不替代
``runledger.ledger.SlurmJobManagerLedger`` 的 SQLite 业务账本（intents /
attempts / job_records / artifacts）。helper 只是 SQLite 账本的唯一远端
写者这一设计目标的过渡实现；接入 SQLite 时应把 ``_action_submit`` 的
claim/最终写回替换为 SQLite ``BEGIN IMMEDIATE`` 事务，``get_attempt_state``
改为查询 ``attempts`` 表。
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import stat
import subprocess
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple

logger = logging.getLogger("runledger.helper")

# --- 文件锁 ---------------------------------------------------------------
try:  # 429pro / POSIX
    import fcntl  # type: ignore
except ImportError:  # pragma: no cover - Windows 测试环境
    fcntl = None

try:  # Windows 备用
    import msvcrt  # type: ignore
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None

_ATTEMPT_ID_NAMESPACE = uuid.NAMESPACE_URL

_SQUEUE_FORMAT = "%i|%T|%k|%V|%S|%e|%r"
_SQUEUE_FIELDS = (
    "job_id",
    "slurm_state",
    "comment",
    "submit_time",
    "start_time",
    "end_time",
    "reason",
)

_SLURM_STATE_MAP = {
    "PENDING": "QUEUED",
    "CONFIGURING": "QUEUED",
    "RUNNING": "RUNNING",
    "COMPLETING": "RUNNING",
    "COMPLETED": "COMPLETED_UNVALIDATED",
    "FAILED": "FAILED",
    "TIMEOUT": "TIMEOUT",
    "NODE_FAIL": "NODE_FAIL",
    "CANCELLED": "CANCELLED",
    "OUT_OF_MEMORY": "FAILED",
    "PREEMPTED": "FAILED",
    "BOOT_FAIL": "NODE_FAIL",
    "DEADLINE": "TIMEOUT",
}

# 已认领、需要拒绝重复 sbatch 的状态
_CLAIMED_STATES = frozenset(
    {"SUBMISSION_PENDING", "SUBMISSION_UNKNOWN", "QUEUED", "RUNNING"}
)


def default_ledger_path() -> Path:
    """账本默认路径（429pro 上位于 ``~/.runledger/``）。"""
    override = os.environ.get("RUNLEDGER_HELPER_LEDGER")
    if override:
        return Path(override).expanduser()
    return Path.home() / ".runledger" / "helper_ledger.json"


def attempt_id_for_token(attempt_token: Any) -> str:
    """与客户端一致的 token -> attempt_id 推导。"""
    return str(
        uuid.uuid5(
            _ATTEMPT_ID_NAMESPACE,
            f"runledger:attempt:{str(attempt_token).strip()}",
        )
    )


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Ledger (JSON + fcntl)
# ---------------------------------------------------------------------------


def _acquire(fd: int) -> None:
    if fcntl is not None:
        fcntl.flock(fd, fcntl.LOCK_EX)
    elif msvcrt is not None:  # pragma: no cover - Windows
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_LOCK, 1)


def _release(fd: int) -> None:
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        elif msvcrt is not None:  # pragma: no cover - Windows
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    except OSError:  # pragma: no cover
        logger.debug("释放账本锁失败", exc_info=True)


def _present(path: Path) -> bool:
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(mode):
        raise ValueError(f"不是普通文件：{path}")
    return True


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("JSON 存在重复字段")
    return fields


def _read_ledger(path: Path) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle, object_pairs_hook=_unique_fields)
    if not isinstance(data, dict) or not isinstance(data.get("attempts"), dict):
        raise ValueError("无效的 attempts 结构")
    if type(data.get("version")) is not int or data["version"] != 1:
        raise ValueError("缺少或不支持的账本版本")
    for token, record in data["attempts"].items():
        if (str(uuid.UUID(token)) != token or not isinstance(record, dict)
                or record.get("token") != token):
            raise ValueError("无效的 token 认领")
        attempt_id = record.get("attempt_id")
        state = record.get("state")
        job_id = record.get("job_id")
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("无效的 attempt_id")
        if not isinstance(state, str) or state not in _CLAIMED_STATES | {"REJECTED"}:
            raise ValueError("无效的认领状态")
        if job_id is not None or state in ("QUEUED", "RUNNING"):
            if not isinstance(job_id, str) or not job_id.isdigit():
                raise ValueError("无效的 job_id")
    return data


def _write_ledger(path: Path, data: Dict[str, Any]) -> None:
    """原子写入：同目录临时文件 + fsync + os.replace。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def _pending_path(path: Path, token: str) -> Path:
    return path.with_name(f"{path.name}.{token}.pending")


class _UnresolvedHistory(ValueError):
    """Existing evidence of an in-flight submission cannot be reconciled."""


@contextlib.contextmanager
def _history(path: Path) -> Iterator[Tuple[Path, Dict[str, Any]]]:
    """新旧入口按相同顺序加锁。旧库只供新入口查询，不迁移或追加。"""
    with contextlib.ExitStack() as locks:
        paths = (path,)
        if path.name in ("helper_ledger.json", "ledger.db"):
            paths = (path.with_name("ledger.db"), path.with_name("helper_ledger.json"))
        for candidate in paths:
            locks.enter_context(ledger_lock(candidate))
        prefixes = tuple(candidate.name + "." for candidate in paths)
        markers = [entry for entry in path.parent.iterdir()
                   if entry.name.startswith(prefixes) and entry.name.endswith(".pending")]
        try:
            histories = [candidate for candidate in paths if _present(candidate)]
            if len(histories) > 1:
                raise ValueError("ledger.db 与 helper_ledger.json 同时存在，需核实历史归属")
            target = histories[0] if histories else path
            ledger = _read_ledger(target) if histories else {"version": 1, "attempts": {}}
            for marker in markers:
                if not marker.name.startswith(target.name + "."):
                    raise ValueError("另一账本路径仍有未决标记")
                token = marker.name[len(target.name) + 1:-len(".pending")]
                attempt_id = marker.read_text(encoding="utf-8")
                record = ledger["attempts"].get(token)
                if record is None or record.get("attempt_id") != attempt_id:
                    raise ValueError("未决标记与账本认领记录不符")
        except (OSError, ValueError) as exc:
            if markers:
                raise _UnresolvedHistory(f"账本存在未决提交，请先对账：{exc}") from exc
            raise ValueError(f"无法读取 {path}：{exc}") from exc
        yield target, ledger


@contextlib.contextmanager
def ledger_lock(path: Path) -> Iterator[None]:
    """在 ``<path>.lock`` 上持有排他锁（临界区），退出时释放。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(path.name + ".lock")
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        _acquire(fd)
        yield
    finally:
        _release(fd)
        os.close(fd)


def _find_by_attempt_id(
    attempts: Mapping[str, Any], attempt_id: str
) -> Optional[Dict[str, Any]]:
    for record in attempts.values():
        if record.get("attempt_id") == attempt_id:
            return record
    return None


# ---------------------------------------------------------------------------
# Protocol helpers
# ---------------------------------------------------------------------------


def _error(
    message: str,
    error_kind: Optional[str] = None,
    **extra: Any,
) -> Dict[str, Any]:
    response: Dict[str, Any] = {
        "success": False,
        "result": None,
        "error": message,
    }
    if error_kind is not None:
        response["error_kind"] = error_kind
    response.update(extra)
    return response


def _ok(**fields: Any) -> Dict[str, Any]:
    response: Dict[str, Any] = {"success": True}
    response.update(fields)
    response["error"] = None
    return response


def _normalise_request(
    request: Mapping[str, Any],
) -> Tuple[str, Dict[str, Any], Optional[str]]:
    """
    把新式 ``action`` 与旧式 ``command/params`` 请求统一为
    ``(action, args, ledger_path)``。
    """
    if not isinstance(request, Mapping):
        raise ValueError("请求必须是 JSON 对象")

    ledger_path = request.get("ledger_path")
    if ledger_path is not None:
        if not isinstance(ledger_path, str):
            raise ValueError("ledger_path 必须是字符串")
        if "\x00" in ledger_path:
            raise ValueError("ledger_path 含 NUL 字符")
        # helper 以 SSH 登录用户身份运行，ledger_path 不是权限边界；但要求
        # 绝对路径（或 ~ 开头），避免相对路径随 ssh 的 cwd 漂移到意外位置。
        if not (ledger_path.startswith("~") or os.path.isabs(ledger_path)):
            raise ValueError(f"ledger_path 必须是绝对路径: {ledger_path!r}")

    if "action" in request:
        action = str(request.get("action") or "").strip()
        args = {k: v for k, v in request.items() if k not in ("action", "ledger_path")}
        return action, args, ledger_path

    command = str(request.get("command") or "").strip()
    params = request.get("params") or {}
    if not isinstance(params, Mapping):
        raise ValueError("params 必须是 JSON 对象")

    if command == "sbatch":
        return "submit", dict(params), ledger_path
    if command == "squeue":
        return "squeue", dict(params), ledger_path
    if command in ("squeue_by_token", "reconcile_by_token"):
        token = params.get("attempt_token")
        return (
            "reconcile" if command == "reconcile_by_token" else "squeue",
            {"token": token},
            ledger_path,
        )
    if command == "scancel":
        return "cancel", dict(params), ledger_path
    if command == "ping":
        return "ping", {}, ledger_path
    return command, dict(params), ledger_path


# ---------------------------------------------------------------------------
# Actions
# ---------------------------------------------------------------------------


def _run(cmd: List[str], timeout: float) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _parse_squeue(stdout: str) -> List[Dict[str, Any]]:
    jobs: List[Dict[str, Any]] = []
    for line in (stdout or "").splitlines():
        if not line.strip():
            continue
        parts = line.split("|")
        if len(parts) < len(_SQUEUE_FIELDS):
            continue
        record = dict(zip(_SQUEUE_FIELDS, parts))
        if record["comment"] in ("", "N/A", "(null)"):
            record["comment"] = None
        for key in ("submit_time", "start_time", "end_time"):
            if record[key] in ("", "N/A", "(null)", "Unknown"):
                record[key] = None
        if record["reason"] in ("", "None", "N/A"):
            record["reason"] = None
        jobs.append(record)
    return jobs


def _squeue(token: Optional[str] = None) -> Dict[str, Any]:
    cmd = ["squeue", "--noheader", f"--format={_SQUEUE_FORMAT}"]
    try:
        result = _run(cmd, timeout=15)
    except subprocess.TimeoutExpired:
        return _error("squeue 超时", "unknown")
    except OSError as exc:
        return _error(f"squeue 不可用：{exc}", "unknown")

    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()[-2000:]
        return _error(f"squeue 失败（exit {result.returncode}）：{detail}", "unknown")

    jobs = _parse_squeue(result.stdout)
    if token is not None:
        expected = f"rl:{token}"
        jobs = [job for job in jobs if job.get("comment") == expected]
    return _ok(jobs=jobs, matched=len(jobs))


def _action_squeue(args: Mapping[str, Any]) -> Dict[str, Any]:
    token = args.get("token") or args.get("attempt_token")
    if token is not None:
        token = str(token).strip()
        if not token:
            return _error("token 不能为空")
    return _squeue(token)


def _action_reconcile(args: Mapping[str, Any]) -> Dict[str, Any]:
    token = args.get("token") or args.get("attempt_token")
    if not token:
        return _error("缺少 token")
    token = str(token).strip()

    result = _squeue(token)
    if not result.get("success"):
        # 查询失败绝不等同于 0 匹配
        return result

    jobs = result.get("jobs") or []
    if not jobs:
        return _ok(
            matched=0,
            job_id=None,
            job_ids=[],
            state="SUBMISSION_UNKNOWN",
            new_state="SUBMISSION_UNKNOWN",
            jobs=[],
            message="未在 squeue 中找到 token 对应的作业（可能已结束超过 MinJobAge）",
        )

    job_ids = [job["job_id"] for job in jobs]
    if len(jobs) == 1:
        job = jobs[0]
        state = _SLURM_STATE_MAP.get(job["slurm_state"], "RUNNING")
        return _ok(
            matched=1,
            job_id=job["job_id"],
            job_ids=job_ids,
            state=state,
            new_state=state,
            jobs=jobs,
            message=f"找到作业 {job['job_id']}，slurm_state={job['slurm_state']}",
        )

    return _ok(
        matched=len(jobs),
        job_id=None,
        job_ids=job_ids,
        state="NEEDS_RECONCILE",
        new_state="NEEDS_RECONCILE",
        jobs=jobs,
        message=f"多匹配冲突：{len(jobs)} 个作业带有同一 token，需人工介入",
    )


def _write_script(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(content)
        if not content.endswith("\n"):
            handle.write("\n")
    os.chmod(path, 0o700)


def _action_submit(
    args: Mapping[str, Any], ledger_path: Path
) -> Dict[str, Any]:
    token_raw = args.get("token") or args.get("attempt_token")
    script = args.get("script")
    script_path = args.get("script_path")
    timeout_sec = args.get("timeout_sec", 120)

    if not token_raw:
        return _error("缺少 token（attempt_token）")
    try:
        token = str(uuid.UUID(str(token_raw).strip()))
    except (ValueError, AttributeError):
        return _error(f"token 不是合法 UUID：{token_raw!r}")

    if script is None and script_path is None:
        return _error("缺少 script 内容或 script_path")
    if script is not None and not isinstance(script, str):
        return _error("script 必须是字符串")
    if script is not None and not script.strip():
        return _error("script 不能为空")
    if script_path is not None and not isinstance(script_path, str):
        return _error("script_path 必须是字符串")

    attempt_id = args.get("attempt_id", attempt_id_for_token(token))
    if not isinstance(attempt_id, str) or not attempt_id.strip():
        return _error("无效的 attempt_id", "rejected", state="REJECTED")

    try:
        replay = _claim(ledger_path, token, attempt_id)
    except _UnresolvedHistory as exc:
        return _error(str(exc), "unknown", attempt_id=attempt_id, state="SUBMISSION_UNKNOWN")
    except (OSError, ValueError) as exc:
        return _error(f"账本拒绝写入：{exc}", "rejected", state="REJECTED")
    if replay is not None:
        return replay
    return _submit_claimed(ledger_path, token, attempt_id, script, script_path, timeout_sec)


def _claim(ledger_path: Path, token: str, attempt_id: str) -> Optional[Dict[str, Any]]:
    with _history(ledger_path) as (target, ledger):
        existing = ledger["attempts"].get(token)
        if existing is not None:
            logger.info("token %s 已认领（state=%s），不重复 sbatch",
                        token, existing.get("state"))
            state = existing["state"]
            if state in ("SUBMISSION_PENDING", "SUBMISSION_UNKNOWN"):
                return _error("已有未决提交，请先对账", "unknown", duplicate=True,
                              attempt_id=existing["attempt_id"], job_id=existing.get("job_id"),
                              state="SUBMISSION_UNKNOWN")
            return _ok(
                attempt_id=existing.get("attempt_id", attempt_id),
                job_id=existing.get("job_id"),
                state=state,
                duplicate=True,
                message=(
                    "该 token 已提交过；返回既有结果，未再次运行 sbatch"
                    if state not in ("REJECTED",)
                    else "该 token 已被 Slurm 明确拒绝；未再次运行 sbatch"
                ),
                result={
                    "attempt_id": existing.get("attempt_id", attempt_id),
                    "job_id": existing.get("job_id"),
                    "state": state,
                },
            )

        if target != ledger_path:
            raise ValueError(f"已有 {target.name}，请先确认旧账本归属，禁止追加或另建")
        claim = {
            "attempt_id": attempt_id,
            "token": token,
            "state": "SUBMISSION_PENDING",
            "job_id": None,
            "script_path": None,
            "created_at": _utc_now_iso(),
            "updated_at": _utc_now_iso(),
        }
        ledger["attempts"][token] = claim
        marker = _pending_path(target, token)
        try:
            marker.write_text(attempt_id, encoding="utf-8")
            _write_ledger(target, ledger)
        except (OSError, ValueError):
            marker.unlink(missing_ok=True)
            raise
    return None


def _submit_claimed(
    ledger_path: Path, token: str, attempt_id: str, script: Optional[str],
    script_path: Optional[str], timeout_sec: float,
) -> Dict[str, Any]:

    # ---- 准备脚本 ----
    generated: Optional[Path] = None
    try:
        if script is not None:
            generated = (
                ledger_path.parent / "scripts" / f"{attempt_id}.sh"
            ).expanduser()
            _write_script(generated, script)
            submit_target = str(generated)
        else:
            submit_target = str(script_path)

        cmd = ["sbatch", "--parsable", "--comment", f"rl:{token}"]
        cmd.append(submit_target)
        logger.info("执行 %s", " ".join(cmd))

        try:
            result = _run(cmd, timeout=float(timeout_sec))
        except subprocess.TimeoutExpired:
            return _finalise(
                ledger_path, token,
                state="SUBMISSION_UNKNOWN", error_kind="unknown",
                message=f"sbatch 超时（{timeout_sec}s）；结果未知，禁止自动重提",
            )
        except FileNotFoundError as exc:
            return _finalise(
                ledger_path, token,
                state="REJECTED", error_kind="rejected",
                message=f"sbatch 不可用：{exc}",
            )
        except OSError as exc:
            return _finalise(
                ledger_path, token,
                state="SUBMISSION_UNKNOWN", error_kind="unknown",
                message=f"sbatch 启动失败：{exc}",
            )

        if result.returncode == 0:
            job_id = (result.stdout or "").strip().split(";")[0].strip()
            if not job_id.isdigit():
                return _finalise(
                    ledger_path, token,
                    state="SUBMISSION_UNKNOWN", error_kind="unknown",
                    message=(
                        "sbatch 退出码 0 但输出无法解析："
                        f"{(result.stdout or '')!r}"
                    ),
                )
            return _finalise(
                ledger_path, token,
                state="QUEUED", job_id=job_id, script_path=str(submit_target),
                message=f"提交成功，job_id={job_id}",
            )

        if result.returncode > 0:
            detail = (result.stderr or result.stdout or "").strip()[-2000:]
            return _finalise(
                ledger_path, token,
                state="REJECTED", error_kind="rejected",
                message=f"sbatch 被拒绝（exit {result.returncode}）：{detail}",
            )

        return _finalise(
            ledger_path, token,
            state="SUBMISSION_UNKNOWN", error_kind="unknown",
            message=f"sbatch 被信号终止（returncode={result.returncode}）",
        )
    finally:
        # 脚本是提交所需的输入；提交完成后不删除，便于审计重放。
        _ = generated


def _finalise(
    ledger_path: Path,
    token: str,
    *,
    state: str,
    job_id: Optional[str] = None,
    script_path: Optional[str] = None,
    message: str,
    error_kind: Optional[str] = None,
) -> Dict[str, Any]:
    """把最终状态写回账本并构造响应。"""
    try:
        with _history(ledger_path) as (target, ledger):
            marker = _pending_path(target, token)
            try:
                claim_id = marker.read_text(encoding="utf-8")
            except OSError:
                claim_id = None
            record = ledger["attempts"].get(token)
            if (record is None or record.get("attempt_id") != claim_id
                    or record.get("state") != "SUBMISSION_PENDING"):
                return _error("sbatch 已调用但账本最终写回失败；提交结果未知，禁止重试",
                              "unknown", attempt_id=claim_id,
                              job_id=job_id, state="SUBMISSION_UNKNOWN")
            record["state"] = state
            if job_id is not None:
                record["job_id"] = job_id
            if script_path is not None:
                record["script_path"] = script_path
            record["updated_at"] = _utc_now_iso()
            _write_ledger(target, ledger)
            with contextlib.suppress(OSError):
                _pending_path(target, token).unlink()
    except (OSError, ValueError) as exc:
        return _error(f"sbatch 已调用但账本写回失败：{exc}；提交结果未知，禁止重试",
                      "unknown", attempt_id=attempt_id_for_token(token),
                      job_id=job_id, state="SUBMISSION_UNKNOWN")

    attempt_id = record["attempt_id"]
    if state in ("REJECTED", "SUBMISSION_UNKNOWN"):
        return _error(
            message,
            error_kind or ("rejected" if state == "REJECTED" else "unknown"),
            attempt_id=attempt_id,
            job_id=job_id,
            state=state,
            result={"attempt_id": attempt_id, "job_id": job_id, "state": state},
        )
    return _ok(
        attempt_id=attempt_id,
        job_id=job_id,
        state=state,
        message=message,
        result={"attempt_id": attempt_id, "job_id": job_id, "state": state},
    )


def _action_state(
    args: Mapping[str, Any], ledger_path: Path
) -> Dict[str, Any]:
    attempt_id = str(args.get("attempt_id") or "").strip()
    token = args.get("token")
    if not attempt_id and not token:
        return _error("缺少 attempt_id 或 token")

    with _history(ledger_path) as (_target, ledger):
        record = None
        if attempt_id:
            record = _find_by_attempt_id(ledger["attempts"], attempt_id)
        if record is None and token:
            record = ledger["attempts"].get(str(token).strip())

    if record is None:
        # helper 从未以该 id 提交过任何作业
        return _ok(
            state="NOT_SUBMITTED",
            attempt_id=attempt_id or attempt_id_for_token(token),
            job_id=None,
        )
    return _ok(
        state=record.get("state") or "SUBMISSION_UNKNOWN",
        attempt_id=record.get("attempt_id"),
        job_id=record.get("job_id"),
    )


def _action_cancel(args: Mapping[str, Any]) -> Dict[str, Any]:
    job_id = args.get("job_id")
    if not job_id or not str(job_id).strip():
        return _error("缺少 job_id")
    job_id = str(job_id).strip()
    try:
        result = _run(["scancel", job_id], timeout=15)
    except subprocess.TimeoutExpired:
        return _error("scancel 超时", "unknown")
    except OSError as exc:
        return _error(f"scancel 不可用：{exc}", "unknown")
    if result.returncode != 0:
        detail = (result.stderr or "").strip()[-2000:]
        return _error(f"scancel 失败（exit {result.returncode}）：{detail}")
    return _ok(cancelled=True, job_id=job_id)


# ---------------------------------------------------------------------------
# sacct integration (clusters with slurmdbd)
# ---------------------------------------------------------------------------

_SACCT_STATE_MAP = {
    "COMPLETED": "COMPLETED_UNVALIDATED",
    "FAILED": "FAILED",
    "TIMEOUT": "TIMEOUT",
    "NODE_FAIL": "NODE_FAIL",
    "CANCELLED": "CANCELLED",
    "CANCELLED+": "CANCELLED",
    "OUT_OF_MEMORY": "FAILED",
    "BOOT_FAIL": "NODE_FAIL",
    "PREEMPTED": "FAILED",
    "RUNNING": "RUNNING",
    "PENDING": "QUEUED",
    "REQUEUED": "QUEUED",
    "SUSPENDED": "QUEUED",
}


def _sacct_available() -> bool:
    """Return True if sacct is on PATH and appears usable."""
    import shutil

    return shutil.which("sacct") is not None


def _sacct_query(job_id: str) -> Dict[str, Any]:
    """
    Query a single job via sacct.

    Returns a response dict with:
      found (bool), state (str|None), exit_code (str|None),
      start (str|None), end (str|None), elapsed (str|None).

    Never raises; failures return success=False.
    """
    if not _sacct_available():
        return _ok(found=False, reason="sacct not available")

    # --parsable2 uses | as delimiter, no trailing |
    # We request both the main job and the .batch step; we keep only the main row.
    fmt = "JobID,State,ExitCode,Start,End,Elapsed"
    cmd = [
        "sacct",
        "--noheader",
        "--parsable2",
        f"--format={fmt}",
        "--jobs",
        str(job_id),
    ]
    try:
        result = _run(cmd, timeout=15)
    except subprocess.TimeoutExpired:
        return _error("sacct 超时", "unknown")
    except OSError as exc:
        return _error(f"sacct 不可用：{exc}", "unknown")

    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()[-2000:]
        return _error(f"sacct 失败（exit {result.returncode}）：{detail}", "unknown")

    lines = [l for l in (result.stdout or "").splitlines() if l.strip()]
    if not lines:
        return _ok(found=False, reason="sacct 无记录")

    # Pick the main job row (JobID without a dot).
    for line in lines:
        parts = line.split("|")
        if len(parts) < 2:
            continue
        row_job_id = parts[0].strip()
        # Skip .batch, .extern, .0, etc.
        if "." in row_job_id:
            continue
        raw_state = parts[1].strip().split(" ")[0]  # strip CANCELLED by signal
        mapped = _SACCT_STATE_MAP.get(raw_state.upper(), "RUNNING")
        return _ok(
            found=True,
            state=mapped,
            slurm_state=raw_state,
            exit_code=parts[2].strip() if len(parts) > 2 else None,
            start=parts[3].strip() if len(parts) > 3 else None,
            end=parts[4].strip() if len(parts) > 4 else None,
            elapsed=parts[5].strip() if len(parts) > 5 else None,
        )

    return _ok(found=False, reason="sacct 无主记录行")


def _action_sacct(args: Mapping[str, Any]) -> Dict[str, Any]:
    job_id = args.get("job_id")
    if not job_id:
        return _error("缺少 job_id")
    return _sacct_query(str(job_id).strip())


def _action_sacct_available(_args: Mapping[str, Any]) -> Dict[str, Any]:
    return _ok(available=_sacct_available())


def _squeue_by_job_id(job_id: str) -> Dict[str, Any]:
    """Query squeue for a specific job_id (not by token)."""
    cmd = ["squeue", "--noheader", f"--format={_SQUEUE_FORMAT}", "--jobs", job_id]
    try:
        result = _run(cmd, timeout=15)
    except subprocess.TimeoutExpired:
        return _error("squeue 超时", "unknown")
    except OSError as exc:
        return _error(f"squeue 不可用：{exc}", "unknown")

    # squeue exits non-zero when job_id is not found (job completed/vanished)
    # That is NOT a query failure — it means the job is not live.
    if result.returncode not in (0, 1):
        detail = (result.stderr or result.stdout or "").strip()[-2000:]
        return _error(
            f"squeue 失败（exit {result.returncode}）：{detail}", "unknown"
        )

    jobs = _parse_squeue(result.stdout)
    jobs = [j for j in jobs if j.get("job_id") == job_id]
    return _ok(jobs=jobs, matched=len(jobs))


def _action_squeue_job(args: Mapping[str, Any]) -> Dict[str, Any]:
    job_id = args.get("job_id")
    if not job_id:
        return _error("缺少 job_id")
    return _squeue_by_job_id(str(job_id).strip())


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def handle_request(
    request: Mapping[str, Any], ledger_path: Optional[Path] = None
) -> Dict[str, Any]:
    """处理单个请求，返回响应 dict（永不向外抛异常）。"""
    path = Path(ledger_path).expanduser() if ledger_path else default_ledger_path()
    try:
        action, args, requested_path = _normalise_request(request)
        if requested_path:
            path = Path(requested_path).expanduser()
        logger.info("处理 action=%s ledger=%s", action, path)

        if action == "ping":
            return _ok(pong=True, version=1, ledger_path=str(path))
        if action == "submit":
            return _action_submit(args, path)
        if action == "squeue":
            return _action_squeue(args)
        if action == "reconcile":
            return _action_reconcile(args)
        if action == "state":
            return _action_state(args, path)
        if action == "cancel":
            return _action_cancel(args)
        if action == "sacct":
            return _action_sacct(args)
        if action == "sacct_available":
            return _action_sacct_available(args)
        if action == "squeue_job":
            return _action_squeue_job(args)
        return _error(f"未知 action：{action!r}")
    except Exception as exc:  # pragma: no cover - 兜底
        logger.exception("请求处理异常")
        return _error(f"内部错误：{exc}")


def _configure_logging() -> None:
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="[%(asctime)s] %(name)s: %(message)s",
    )


def main(argv: Optional[List[str]] = None) -> int:
    """
    读取 stdin 的 JSON 请求，输出 JSON 响应。始终 exit 0：业务失败通过
    ``success=false`` 表达（SSH 退出码 255 才代表连接失败）。
    """
    _configure_logging()
    try:
        raw = sys.stdin.read()
        if not raw or not raw.strip():
            response = _error("stdin 为空")
        else:
            try:
                request = json.loads(raw)
            except json.JSONDecodeError as exc:
                response = _error(f"JSON 解析失败：{exc}")
            else:
                response = handle_request(request)
    except Exception as exc:  # pragma: no cover - 兜底
        logger.exception("主入口异常")
        response = _error(f"内部错误：{exc}")

    sys.stdout.write(json.dumps(response, ensure_ascii=False) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""无需远端安装 RunLedger 的纯 SSH 直连调度器适配器（``SshDirectBackend``）。

与普通 SSH 客户端一致：使用系统 ``ssh``（BatchMode、严格主机密钥检查），
在远端调用自包含的标准库 ``remote_agent``（通过 ``python3 -c`` 经 stdin 传 JSON 请求）。

错误语义与全项目一致：
- ``submit``：明确拒绝（workdir 不存在/不可写、sbatch 不在 PATH、sbatch 退出码 > 0）
  返回 ``REJECTED``；SSH 超时、连接中断、协议解析失败返回 ``SUBMISSION_UNKNOWN``，绝不重投。
- 查询方法（``reconcile`` / ``job_status`` / ``squeue`` / ``ping``）：传输或调度器查询
  失败抛出异常，绝不伪装成 ``matched=0``。
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import uuid
from typing import Any, Dict, List, Mapping, Optional

from ..models import AttemptState, ReconciliationResult, SubmissionResult
from ..remote_agent import _self_contained_source, remote_agent_installer, remote_agent_wrapper_installer
from .ssh import SSHBackendError, SSHConnectionError, SSHProtocolError, SSHTimeoutError
from ..errors import SbatchOutcomeUnknown, SbatchRejected

logger = logging.getLogger(__name__)


def attempt_id_for_token(attempt_token: Any) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"runledger:attempt:{str(attempt_token).strip()}")


def _state_from_name(value: Any, default: AttemptState) -> AttemptState:
    if isinstance(value, AttemptState):
        return value
    if isinstance(value, str):
        try:
            return AttemptState(value)
        except ValueError:
            pass
    return default


class SshDirectBackend:
    """通过系统 SSH 直接驱动远端 Slurm 命令与回执（零远端包安装）。"""

    def __init__(
        self,
        host: str,
        user: Optional[str] = None,
        port: Optional[int] = None,
        identity_file: Optional[str] = None,
        timeout_sec: float = 30,
        submit_timeout_sec: float = 180,
        connect_timeout_sec: float = 10,
        strict_host_key: bool = True,
    ) -> None:
        for label, value in (("host", host), ("user", user)):
            if value is not None:
                if not str(value).strip() or str(value).startswith("-") or any(c.isspace() for c in str(value)):
                    raise ValueError(f"非法的 SSH {label}: {value!r}")
        self.host = str(host)
        self.user = str(user) if user else None
        self.port = int(port) if port is not None else None
        if self.port is not None and not (1 <= self.port <= 65535):
            raise ValueError(f"非法端口: {self.port}")
        self.identity_file = os.path.normpath(os.path.expanduser(identity_file)) if identity_file else None
        self.timeout_sec = float(timeout_sec)
        self.submit_timeout_sec = float(submit_timeout_sec)
        self.connect_timeout_sec = float(connect_timeout_sec)
        self.strict_host_key = bool(strict_host_key)
        self.ssh_target = f"{self.user}@{self.host}" if self.user else self.host
        self._agent_cmd: Optional[str] = None
        self._agent_ready = False
        self._sacct_cache: Optional[bool] = None

    def _ssh_base_argv(self) -> List[str]:
        ssh_exe = os.environ.get("RUNLEDGER_SSH_EXECUTABLE") or shutil.which("ssh") or "ssh"
        cmd = [
            ssh_exe,
            "-o", "BatchMode=yes",
            "-o", f"ConnectTimeout={int(self.connect_timeout_sec)}",
            "-o", f"StrictHostKeyChecking={'yes' if self.strict_host_key else 'accept-new'}",
        ]
        if self.port is not None:
            cmd.extend(["-p", str(self.port)])
        if self.identity_file:
            cmd.extend(["-o", "IdentitiesOnly=yes"])
            cmd.extend(["-i", self.identity_file])
        cmd.append(self.ssh_target)
        return cmd

    def _ssh_argv(self) -> List[str]:
        self._ensure_agent()
        cmd = self._ssh_base_argv()
        cmd.append(self._get_agent_command())
        return cmd

    def _get_agent_command(self) -> str:
        if self._agent_cmd is None:
            _install, exec_cmd, _sha = remote_agent_installer()
            self._agent_cmd = exec_cmd
        return self._agent_cmd

    def _ensure_agent(self) -> None:
        """确保远端用户缓存目录中有内容寻址的 agent 脚本（最多每实例安装一次）。"""
        if self._agent_ready:
            return
        install_cmd, exec_cmd, _sha = remote_agent_installer()
        source = _self_contained_source().encode("utf-8")
        wrap_cmd, wrap_script = remote_agent_wrapper_installer()
        argv = self._ssh_base_argv()
        try:
            proc = subprocess.run(
                [*argv, install_cmd], input=source, capture_output=True, timeout=self.timeout_sec,
            )
            if proc.returncode == 0:
                proc = subprocess.run(
                    [*self._ssh_base_argv(), wrap_cmd], input=wrap_script.encode("utf-8"),
                    capture_output=True, timeout=self.timeout_sec,
                )
        except subprocess.TimeoutExpired as exc:
            raise SSHTimeoutError("安装远端临时执行器超时") from exc
        except OSError as exc:
            raise SSHConnectionError(f"无法启动 ssh: {exc}") from exc
        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace") if isinstance(proc.stderr, bytes) else str(proc.stderr)
            raise SSHConnectionError(f"远端执行器初始化失败（需要远端 python3 及用户家目录写权限）: {err.strip()[-300:]}")
        self._agent_cmd = exec_cmd
        self._agent_ready = True

    def _call_agent(self, payload: Mapping[str, Any], timeout: float) -> Dict[str, Any]:
        argv = self._ssh_argv()
        body = json.dumps(dict(payload), ensure_ascii=False)
        try:
            proc = subprocess.run(
                argv, input=body, capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            raise SSHTimeoutError(f"SSH 调用超时（{timeout:g}s）: {payload.get('action')}") from exc
        except OSError as exc:
            raise SSHConnectionError(f"无法启动系统 ssh: {exc}") from exc

        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or "").strip()[-1500:]
            if proc.returncode == 255:
                raise SSHConnectionError(f"SSH 连接失败 (exit 255): {detail}")
            raise SSHBackendError(f"远端 agent 异常退出 (exit {proc.returncode}): {detail}")

        stdout = proc.stdout or ""
        for line in reversed(stdout.splitlines()):
            line = line.strip()
            if line.startswith("{") and line.endswith("}"):
                try:
                    data = json.loads(line)
                except ValueError:
                    continue
                if isinstance(data, dict):
                    return data
        raise SSHProtocolError(f"远端 agent 未返回有效 JSON（stderr={ (proc.stderr or '')[-300:]!r }）")

    # -- 统一网关接口 -------------------------------------------------------

    def submit(
        self,
        job_script: str,
        attempt_token: Any,
        *,
        workdir: str,
        attempt_id: Optional[str] = None,
    ) -> SubmissionResult:
        token = uuid.UUID(str(attempt_token))
        aid = str(uuid.UUID(str(attempt_id))) if attempt_id else str(attempt_id_for_token(token))
        if not isinstance(job_script, str) or not job_script.strip():
            raise ValueError("job_script 不能为空")

        request = {
            "action": "submit",
            "token": str(token),
            "attempt_id": aid,
            "script": job_script,
            "workdir": workdir,
            "timeout_sec": max(10, self.submit_timeout_sec - 30),
            "export_base": _script_export_base(job_script),
        }
        try:
            resp = self._call_agent(request, timeout=self.submit_timeout_sec)
        except SSHBackendError as exc:
            # 传输或远端进程异常：作业可能已被接受
            return SubmissionResult(
                success=False, attempt_id=aid, job_id=None,
                state=AttemptState.SUBMISSION_UNKNOWN, error_message=str(exc), attempt_token=str(token),
            )

        rstate = resp.get("state")
        job_id = resp.get("job_id")
        if resp.get("success") and job_id and str(job_id).isdigit():
            st = _state_from_name(rstate, AttemptState.QUEUED)
            if st not in (AttemptState.QUEUED, AttemptState.RUNNING, AttemptState.COMPLETED_UNVALIDATED):
                st = AttemptState.QUEUED
            return SubmissionResult(
                success=True, attempt_id=aid, job_id=str(job_id), state=st,
                error_message=None, attempt_token=str(token),
            )

        if rstate == "REJECTED" or (resp.get("error_kind") == "rejected" and resp.get("stage") in (None, "preflight", "sbatch", "write_script")):
            msg = str(resp.get("error") or resp.get("message") or "sbatch rejected")
            return SubmissionResult(
                success=False, attempt_id=aid, job_id=None,
                state=AttemptState.REJECTED, error_message=msg, attempt_token=str(token),
            )

        msg = str(resp.get("error") or resp.get("message") or "submission outcome unknown")
        return SubmissionResult(
            success=False, attempt_id=aid, job_id=str(job_id) if job_id else None,
            state=AttemptState.SUBMISSION_UNKNOWN, error_message=msg, attempt_token=str(token),
        )

    def reconcile_detail(
        self,
        attempt_token: Any,
        *,
        workdir: str,
        attempt_id: Optional[str] = None,
        job_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        token = str(uuid.UUID(str(attempt_token)))
        resp = self._call_agent(
            {
                "action": "reconcile",
                "token": token,
                "workdir": workdir,
                "attempt_id": str(attempt_id) if attempt_id else None,
                "job_id": str(job_id) if job_id else None,
            },
            timeout=self.timeout_sec + 15,
        )
        if not resp.get("success"):
            raise SSHBackendError(str(resp.get("error") or "reconcile 查询失败"))
        return resp

    def reconcile_by_token(self, attempt_token: Any) -> ReconciliationResult:
        # 兼容旧接口（不带 workdir/attempt_id 时仅能查 squeue）
        token = str(uuid.UUID(str(attempt_token)))
        jobs = self.squeue_by_token(token)
        if len(jobs) == 1:
            job = jobs[0]
            return ReconciliationResult(
                matched=1, job_id=job.job_id, job_ids=[job.job_id],
                new_state=_slurm_to_attempt(job.slurm_state),
                message=f"找到作业 {job.job_id} ({job.slurm_state})",
            )
        if len(jobs) > 1:
            return ReconciliationResult(
                matched=len(jobs), job_id=None, job_ids=[j.job_id for j in jobs],
                new_state=AttemptState.NEEDS_RECONCILE, message="多匹配冲突",
            )
        return ReconciliationResult(
            matched=0, job_id=None, job_ids=[], new_state=AttemptState.SUBMISSION_UNKNOWN,
            message="未在实时队列中找到 token（不等于未提交）",
        )

    def squeue_raw(self, limit: int = 100) -> List[Dict[str, Any]]:
        resp = self._call_agent({"action": "list", "limit": limit}, timeout=self.timeout_sec)
        if not resp.get("success"):
            raise SSHBackendError(str(resp.get("error") or "squeue 失败"))
        return list(resp.get("jobs") or [])

    def job_status(self, job_id: str) -> Dict[str, Any]:
        jid = str(job_id).strip()
        if not jid.isdigit():
            raise ValueError(f"非法 job_id: {job_id!r}")
        resp = self._call_agent({"action": "job_status", "job_id": jid}, timeout=self.timeout_sec)
        if not resp.get("success"):
            raise SSHBackendError(str(resp.get("error") or "job 状态查询失败"))
        return resp

    def cancel_checked(self, job_id: str) -> Dict[str, Any]:
        jid = str(job_id).strip()
        if not jid.isdigit():
            raise ValueError(f"非法 job_id: {job_id!r}")
        resp = self._call_agent({"action": "cancel", "job_id": jid}, timeout=self.timeout_sec + 10)
        return resp

    def scancel(self, job_id: str) -> bool:
        try:
            return bool(self.cancel_checked(job_id).get("cancel_requested"))
        except (SSHBackendError, ValueError):
            return False

    def ping(self) -> Dict[str, Any]:
        return self._call_agent({"action": "ping"}, timeout=min(self.timeout_sec, 15))

    def check_artifacts(self, workdir: str, checks: List[Dict[str, Any]]) -> Dict[str, Any]:
        resp = self._call_agent(
            {"action": "artifacts", "workdir": workdir, "checks": checks},
            timeout=max(self.timeout_sec, 60),
        )
        if not resp.get("success"):
            raise SSHBackendError(str(resp.get("error") or "产物检查失败"))
        return resp

    def sacct_available(self) -> bool:
        if self._sacct_cache is None:
            try:
                self._sacct_cache = bool(self.ping().get("sacct_available"))
            except SSHBackendError:
                self._sacct_cache = False
        return self._sacct_cache

    # -- 兼容后端接口（供 SlurmJobManagerLedger 旧入口等使用） ----------------

    def sbatch(self, script_path: str, attempt_token: Any = None) -> Optional[str]:
        from pathlib import Path

        path = Path(script_path)
        script_text = path.read_text(encoding="utf-8")
        workdir = str(path.parent.resolve())
        token = attempt_token or str(uuid.uuid4())
        res = self.submit(script_text, token, workdir=workdir)
        if res.state == AttemptState.REJECTED:
            raise SbatchRejected(res.error_message or "rejected")
        if not res.success or not res.job_id:
            raise SbatchOutcomeUnknown(res.error_message or "unknown")
        return str(res.job_id)

    def squeue(self) -> list:
        from ..models import JobRecord

        return [
            JobRecord(
                job_id=str(j["job_id"]), slurm_state=str(j.get("slurm_state") or j.get("state")),
                comment=j.get("comment"), reason=j.get("reason"),
                submit_time=j.get("submit_time"), start_time=j.get("start_time"), end_time=j.get("end_time"),
                name=j.get("name"), partition=j.get("partition"), user=j.get("user"),
            )
            for j in self.squeue_raw(limit=0)
        ]

    def squeue_by_token(self, attempt_token: Any) -> list:
        token = str(attempt_token)
        return [j for j in self.squeue() if j.comment == f"rl:{token}"]

    def squeue_by_job_id(self, job_id: str) -> dict:
        res = self.job_status(job_id)
        jobs = [res["job"]] if res.get("job") else []
        return {"success": True, "jobs": jobs, "matched": len(jobs)}


def _slurm_to_attempt(slurm_state: str) -> AttemptState:
    mapping = {
        "PENDING": AttemptState.QUEUED, "CONFIGURING": AttemptState.QUEUED,
        "RUNNING": AttemptState.RUNNING, "COMPLETING": AttemptState.RUNNING,
        "COMPLETED": AttemptState.COMPLETED_UNVALIDATED, "FAILED": AttemptState.FAILED,
        "TIMEOUT": AttemptState.TIMEOUT, "CANCELLED": AttemptState.CANCELLED,
        "NODE_FAIL": AttemptState.NODE_FAIL, "OUT_OF_MEMORY": AttemptState.FAILED,
        "PREEMPTED": AttemptState.FAILED,
    }
    return mapping.get((slurm_state or "").upper(), AttemptState.RUNNING)


def _script_export_base(script_text: str) -> str:
    from ..receipts import parse_sbatch_directives, split_script

    try:
        directives, _ = split_script(script_text)
        opts = parse_sbatch_directives(directives)
    except ValueError:
        return "ALL"
    value = opts.get("export")
    if value is None:
        return "ALL"
    value = str(value).strip()
    return value if value else "NONE"
    return "ALL"

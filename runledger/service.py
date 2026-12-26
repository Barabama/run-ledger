"""统一业务服务层（``RunService``）。

Python SDK、CLI 与 MCP 共享此服务，统一执行：
预览授权持久化 → 原子审批消费 + 幂等认领 → 事务外调度器提交 → 防迟到覆盖的证据写回 →
回执/队列/accounting 融合对账 → 确认式取消与通用产物验收。

核心仅依赖标准库。本模块本身不 import ``mcp`` 或第三方包。
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import secrets
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional

from .backends.fake_slurm import FakeSlurmBackend
from .backends.local import LocalSlurmError
from .backends.ssh import SSHBackend, SSHBackendError
from .backends.ssh_direct import SshDirectBackend
from .config import Config, ConfigError, get_config
from .errors import PlanError, SbatchOutcomeUnknown, SbatchRejected
from .ledger import SlurmJobManagerLedger, _get_db_connection
from .models import Artifact, ArtifactValidationState, Attempt, AttemptState, Intent, ReconciliationResult, ResourceSpec
from .planning import SubmissionPlan, target_key_for
from .receipts import validate_receipt_payload

logger = logging.getLogger(__name__)

DEFAULT_GRANT_TTL_SEC = 86400.0  # 24 小时（可配置）；预览凭据持久化，不随 MCP 进程退出失效
_HEX32_RE = re.compile(r"^[0-9a-f]{32}$")
_CLUSTER_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

EXIT_OK = 0
EXIT_BUSINESS = 1
EXIT_TRANSPORT = 2
EXIT_NEEDS_RECONCILE = 3
EXIT_USAGE = 4

_SLURM_TO_ATTEMPT = {
    "PENDING": AttemptState.QUEUED,
    "CONFIGURING": AttemptState.QUEUED,
    "REQUEUED": AttemptState.QUEUED,
    "RUNNING": AttemptState.RUNNING,
    "COMPLETING": AttemptState.RUNNING,
    "COMPLETED": AttemptState.COMPLETED_UNVALIDATED,
    "FAILED": AttemptState.FAILED,
    "TIMEOUT": AttemptState.TIMEOUT,
    "NODE_FAIL": AttemptState.NODE_FAIL,
    "BOOT_FAIL": AttemptState.NODE_FAIL,
    "CANCELLED": AttemptState.CANCELLED,
    "OUT_OF_MEMORY": AttemptState.FAILED,
    "PREEMPTED": AttemptState.FAILED,
    "DEADLINE": AttemptState.TIMEOUT,
    "SUSPENDED": AttemptState.RUNNING,
    "RESIZING": AttemptState.RUNNING,
    "STAGE_OUT": AttemptState.RUNNING,
    "SIGNALING": AttemptState.RUNNING,
    "REQUEUE_HOLD": AttemptState.QUEUED,
    "RESV_DEL_HOLD": AttemptState.QUEUED,
}


class RunServiceError(RuntimeError):
    """RunService 可预期业务错误，携带退出码映射 ``kind``。"""

    def __init__(self, message: str, code: str = "error", kind: str = "business", details: Optional[dict] = None):
        super().__init__(message)
        self.message = message
        self.code = code
        self.kind = kind  # business | transport | reconcile | usage
        self.details = dict(details or {})

    def exit_code(self) -> int:
        return {
            "business": EXIT_BUSINESS, "transport": EXIT_TRANSPORT,
            "reconcile": EXIT_NEEDS_RECONCILE, "usage": EXIT_USAGE,
        }.get(self.kind, EXIT_BUSINESS)

    def to_dict(self) -> Dict[str, Any]:
        data = {"success": False, "error": self.code, "message": self.message}
        data.update(self.details)
        return data


def default_state_dir() -> Path:
    override = os.environ.get("RUNLEDGER_STATE_DIR")
    if override and override.strip():
        return Path(override).expanduser()
    cfg_dir = os.environ.get("RUNLEDGER_CONFIG_DIR")
    if cfg_dir and cfg_dir.strip():
        return Path(cfg_dir).expanduser() / "state"
    return Path.home() / ".runledger" / "clusters"


def _default_ledger_path(cluster_name: str) -> Path:
    safe = cluster_name if _CLUSTER_NAME_RE.match(cluster_name) else hashlib.sha256(cluster_name.encode()).hexdigest()[:16]
    return default_state_dir() / safe / "ledger.db"


def _serialize_attempt(attempt: Attempt) -> Dict[str, Any]:
    return {
        "attempt_id": str(attempt.attempt_id),
        "attempt_number": attempt.attempt_number,
        "attempt_token": str(attempt.attempt_token),
        "intent_key": attempt.intent_key,
        "job_id": attempt.job_id,
        "state": attempt.state.value,
        "exit_code": attempt.exit_code,
        "reason": attempt.reason,
        "created_at": attempt.created_at.isoformat() if attempt.created_at else None,
        "submitted_at": attempt.submitted_at.isoformat() if attempt.submitted_at else None,
        "started_at": attempt.started_at.isoformat() if attempt.started_at else None,
        "exited_at": attempt.exited_at.isoformat() if attempt.exited_at else None,
        "resource_fingerprint": attempt.resource_fingerprint,
    }


def _attempt_result(
    attempt: Attempt,
    *,
    outcome: str,
    success: bool,
    message: str = "",
    needs_reconcile: bool = False,
    warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    data = _serialize_attempt(attempt)
    data.update(
        success=success,
        outcome=outcome,  # submitted | reused | rejected | unknown | blocked
        message=message or attempt.reason or "",
        needs_reconcile=needs_reconcile,
        warnings=list(warnings or []),
    )
    return data


class RunService:
    """RunLedger 统一服务（线程安全；按集群懒加载账本与网关）。"""

    def __init__(
        self,
        config: Optional[Config] = None,
        *,
        db_path: Optional[str | os.PathLike[str]] = None,
        gateway_factory: Optional[Callable[[Any], Any]] = None,
        default_gateway: Any = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._config = config
        self._db_path_override = Path(db_path) if db_path is not None else None
        self._gateway_factory = gateway_factory
        self._default_gateway = default_gateway
        self._clock = clock
        self._ledgers: Dict[str, SlurmJobManagerLedger] = {}
        self._gateways: Dict[str, Any] = {}

    def config(self) -> Config:
        return self._config if self._config is not None else get_config()

    def get_profile(self, cluster: Optional[str] = None, *, require_explicit: bool = True):
        cfg = self.config()
        try:
            return cfg.get_cluster(cluster, require_explicit=require_explicit)
        except ConfigError as exc:
            raise RunServiceError(str(exc), code="cluster_config_error", kind="usage") from exc

    def ledger_for(self, cluster: str) -> SlurmJobManagerLedger:
        ledger = self._ledgers.get(cluster)
        if ledger is not None:
            return ledger
        db_path = self._db_path_override if self._db_path_override is not None else _default_ledger_path(cluster)
        ledger = SlurmJobManagerLedger(str(db_path))
        self._ledgers[cluster] = ledger
        return ledger

    def gateway_for(self, cluster: str) -> Any:
        if self._default_gateway is not None:
            return self._default_gateway
        gateway = self._gateways.get(cluster)
        if gateway is not None:
            return gateway
        profile = self.get_profile(cluster, require_explicit=False)
        if self._gateway_factory is not None:
            gateway = self._gateway_factory(profile)
        else:
            gateway = self._build_gateway(profile)
        self._gateways[cluster] = gateway
        return gateway

    @staticmethod
    def _build_gateway(profile: Any) -> Any:
        mode = profile.mode
        if mode == "ssh":
            return SshDirectBackend(
                host=profile.host, user=profile.user, port=profile.port,
                identity_file=profile.identity_file,
                timeout_sec=profile.timeout_sec, submit_timeout_sec=profile.submit_timeout_sec,
                strict_host_key=profile.strict_host_key,
            )
        if mode == "helper":
            kwargs = profile.to_ssh_config()
            identity = kwargs.pop("identity_file", None)
            if identity:
                kwargs["ssh_key"] = identity
            return SSHBackend(**kwargs)
        if mode == "local":
            from .backends.local import LocalBackend
            return LocalBackend(timeout_sec=profile.timeout_sec, sbatch_timeout_sec=profile.submit_timeout_sec)
        raise RunServiceError(f"集群 {profile.name} 不支持自动网关（mode={mode}）", code="mode_unsupported", kind="usage")

    # ------------------------------------------------------------------
    # 预览与审批（持久化、跨进程、一次消费）
    # ------------------------------------------------------------------

    def build_plan(
        self,
        *,
        cluster: Optional[str] = None,
        job_script: Optional[str] = None,
        spec_file: Optional[str | os.PathLike[str]] = None,
        spec_dict: Optional[Mapping[str, Any]] = None,
        workdir: Optional[str] = None,
        resources: Optional[ResourceSpec | Mapping[str, Any]] = None,
        intent: Optional[Intent] = None,
    ) -> SubmissionPlan:
        """编译 ``SubmissionPlan``（纯本地计算，不写账本、不发起网络）。

        目标集群解析顺序：显式 ``cluster`` 参数 > ``spec`` 中的 ``cluster.name`` > 配置 ``default``。
        """
        try:
            if intent is not None:
                rspec = resources if isinstance(resources, ResourceSpec) else (ResourceSpec(**resources) if resources else ResourceSpec())
                script = job_script or self._render_script_for_intent(intent, rspec)
                target_cluster = cluster or self.get_profile(None, require_explicit=True).name
                plan = SubmissionPlan.from_intent(intent, rspec, script, cluster=target_cluster, config=self.config())
            elif spec_file is not None:
                if resources is not None or workdir is not None:
                    import tomllib as _toml
                    doc = _toml.loads(Path(spec_file).read_bytes().decode("utf-8"))
                    plan = self._plan_from_spec_with_overrides(doc, resources, workdir, cluster)
                else:
                    plan = SubmissionPlan.from_toml(spec_file, cluster=cluster, config=self.config())
            elif spec_dict is not None:
                plan = self._plan_from_spec_with_overrides(dict(spec_dict), resources, workdir, cluster)
            elif job_script is not None:
                plan = SubmissionPlan.from_script(
                    job_script, cluster=cluster, workdir=workdir,
                    resources=resources, config=self.config(), require_explicit_cluster=True,
                )
            else:
                raise PlanError("预览需要 job_script、spec_file 或 spec_dict")
        except PlanError as exc:
            raise RunServiceError(str(exc), code=exc.code, kind="usage") from exc
        except ConfigError as exc:
            raise RunServiceError(str(exc), code="config_error", kind="usage") from exc
        except (ValueError, OSError) as exc:
            raise RunServiceError(str(exc), code="plan_error", kind="usage") from exc

        return plan

    def preview_submit(
        self,
        *,
        cluster: Optional[str] = None,
        job_script: Optional[str] = None,
        spec_file: Optional[str | os.PathLike[str]] = None,
        spec_dict: Optional[Mapping[str, Any]] = None,
        workdir: Optional[str] = None,
        resources: Optional[ResourceSpec | Mapping[str, Any]] = None,
        intent: Optional[Intent] = None,
        ttl_sec: Optional[float] = None,
    ) -> Dict[str, Any]:
        plan = self.build_plan(
            cluster=cluster, job_script=job_script, spec_file=spec_file,
            spec_dict=spec_dict, workdir=workdir, resources=resources, intent=intent,
        )
        profile = self.get_profile(plan.cluster, require_explicit=True)
        return self._store_preview_plan(plan, profile, ttl_sec=ttl_sec)

    def _store_preview_plan(self, plan: SubmissionPlan, profile: Any, ttl_sec: Optional[float] = None) -> Dict[str, Any]:
        ledger = self.ledger_for(profile.name)
        ttl = float(ttl_sec) if ttl_sec is not None else float(profile.approval_ttl_sec or DEFAULT_GRANT_TTL_SEC)
        if ttl <= 0:
            raise RunServiceError("approval TTL 必须大于 0", code="invalid_ttl", kind="usage")
        digest = secrets.token_hex(16)
        stored = ledger.store_approval_grant(
            digest=digest,
            cluster=profile.name,
            action="submit",
            target_key=target_key_for(profile),
            spec={"kind": "submission_plan", "plan": plan.to_dict(include_script=True)},
            ttl_sec=ttl,
        )
        plan_out = plan.to_dict(include_script=True)
        preview_block = {
            "cluster": plan.cluster,
            "job_script": plan.script,
            "script_sha256": plan.script_sha256,
            "original_script_sha256": plan.original_script_sha256,
            "workdir": plan.workdir,
            "intent_key": plan.intent_key,
            "identity_scope": plan.identity_scope,
            "resources": plan.resources,
            "expected_artifacts": plan.expected_artifacts,
            "digest": digest,
            "approval_digest": digest,
            "plan_hash": plan.plan_hash,
            "expires_at": stored["expires_at_epoch"],
            "expires_in_sec": ttl,
            "warning": (
                "Preview only — nothing has been submitted. Show this plan (script, workdir, resources) to the user. "
                "Only after the user explicitly approves, call rl_submit with this approval_digest. "
                "The digest works across processes, remains valid until expiry, and is consumed atomically on use."
            ),
        }
        return {
            "success": True,
            "preview": preview_block,
            "approval_digest": digest,
            "plan_hash": plan.plan_hash,
            "plan": plan_out,
            "guarantees": plan.guarantees,
            "diagnostics": plan.diagnostics,
            "next_step": (
                "向用户展示预览并等待明确批准；批准后调用 rl_submit(cluster=..., approval_digest=...) "
                "或 `runledger submit --approval-digest ...` 执行一次。"
            ),
        }

    @staticmethod
    def _render_script_for_intent(intent: Intent, resources: ResourceSpec) -> str:
        from .planning import _script_from_command
        return _script_from_command(intent.command, intent.workdir, resources)

    def _plan_from_spec_with_overrides(
        self,
        doc: Dict[str, Any],
        resources: Optional[ResourceSpec | Mapping[str, Any]],
        workdir: Optional[str],
        profile: Any,
    ) -> SubmissionPlan:
        target_cluster = profile if isinstance(profile, str) else getattr(profile, "name", None)
        doc = dict(doc)
        if resources is not None:
            existing = doc.get("resources")
            if isinstance(existing, Mapping) and not isinstance(resources, ResourceSpec):
                merged: Dict[str, Any] = dict(existing)
                merged.update(resources)
                doc["resources"] = merged
            else:
                doc["resources"] = resources.to_dict() if isinstance(resources, ResourceSpec) else dict(resources)
        if workdir:
            intent_section = dict(doc.get("intent")) if isinstance(doc.get("intent"), Mapping) else {}
            intent_section["workdir"] = workdir
            doc["intent"] = intent_section
        return SubmissionPlan.from_toml(doc, cluster=target_cluster, config=self.config())

    # ------------------------------------------------------------------
    # 提交执行
    # ------------------------------------------------------------------

    def submit(
        self,
        *,
        approval_digest: Optional[str] = None,
        plan: Optional[SubmissionPlan | Mapping[str, Any]] = None,
        intent: Optional[Intent] = None,
        resources: Optional[ResourceSpec] = None,
        script: Optional[str] = None,
        cluster: Optional[str] = None,
        job_script: Optional[str] = None,
        workdir: Optional[str] = None,
        caller: str = "api",
        enforce_approval: bool = False,
    ) -> Dict[str, Any]:
        """统一提交入口。

        - 凭据模式：传 ``approval_digest``（由 :meth:`preview_submit` 生成）。
          **只需 digest**，脚本与参数从持久化预览记录中取回，原子校验消费。
        - Python SDK 直接调用：传 ``plan`` 或 ``intent + resources``（或 ``job_script``），
          默认不强制 digest（遵循 D04），但仍强制同一套原子幂等认领。
        """
        digest_to_use: Optional[str] = None
        target_key_expected: Optional[str] = None

        if approval_digest is not None:
            if not isinstance(approval_digest, str) or not _HEX32_RE.match(approval_digest.strip()):
                raise RunServiceError("approval_digest 格式无效（应为 32 位十六进制）", code="approval_invalid", kind="usage")
            digest_to_use = approval_digest.strip()
            grant_info, found_cluster = self._find_grant(digest_to_use, cluster)
            if grant_info and grant_info.get("cluster_mismatch_grant"):
                raise RunServiceError(
                    f"approval_digest 属于集群 '{grant_info['actual_cluster']}'，不能用于集群 '{cluster}' 提交",
                    code="approval_cluster_mismatch", kind="usage",
                    details={"expected_cluster": grant_info["actual_cluster"], "requested_cluster": cluster},
                )
            if grant_info is None or grant_info.get("action") != "submit":
                raise RunServiceError("approval_digest 不存在或用途不符，请重新预览", code="approval_invalid", kind="usage")
            spec = grant_info.get("spec") or {}
            plan_dict = spec.get("plan")
            if not isinstance(plan_dict, dict):
                raise RunServiceError("该 digest 不是提交计划凭据", code="approval_invalid", kind="usage")
            profile = self.get_profile(found_cluster, require_explicit=True)
            current_tkey = target_key_for(profile)
            if grant_info["target_key"] != current_tkey:
                plan_cluster = plan_dict.get("cluster")
                if plan_cluster and plan_cluster != profile.name:
                    raise RunServiceError(
                        f"approval_digest 对应的计划属于集群 '{plan_cluster}'，与目标集群 '{profile.name}' 不一致",
                        code="approval_cluster_mismatch", kind="usage",
                        details={"expected_cluster": plan_cluster, "requested_cluster": profile.name},
                    )
                raise RunServiceError(
                    "自预览以来集群连接配置（host/user/port/模式等）已变化，拒绝用旧批准提交",
                    code="target_changed", kind="usage", details={"state": "BLOCKED"},
                )
            target_key_expected = current_tkey
            script_to_run = plan_dict["script"]
            workdir_to_run = plan_dict["workdir"]
            intent_key = plan_dict["intent_key"]
            resource_fp = plan_dict["resource_fingerprint"]
            expected_artifacts = plan_dict.get("expected_artifacts") or []
            intent_command = plan_dict.get("command") or script_to_run
            input_manifest = plan_dict.get("input_manifest") or {}
            ledger = self.ledger_for(found_cluster)
            profile_name = profile.name
        elif plan is not None or intent is not None or job_script is not None:
            profile = self.get_profile(cluster, require_explicit=True)
            try:
                if plan is not None:
                    sp = plan if isinstance(plan, SubmissionPlan) else self._plan_from_dict(dict(plan))
                    if sp.cluster != profile.name:
                        raise RunServiceError(
                            f"plan 的集群 {sp.cluster} 与请求的 {profile.name} 不一致",
                            code="cluster_conflict", kind="usage",
                        )
                    if sp.target_key != target_key_for(profile):
                        raise RunServiceError("plan 的目标绑定与当前集群配置不一致", code="target_changed", kind="usage")
                elif intent is not None:
                    rspec = resources or ResourceSpec()
                    script_text = script or self._render_script_for_intent(intent, rspec)
                    sp = SubmissionPlan.from_intent(intent, rspec, script_text, cluster=profile.name, config=self.config())
                else:
                    sp = SubmissionPlan.from_script(
                        job_script, cluster=profile.name, workdir=workdir, config=self.config()
                    )
            except PlanError as exc:
                raise RunServiceError(str(exc), code=exc.code, kind="usage") from exc

            intent_command = sp.command or sp.script
            workdir_to_run = sp.workdir
            script_to_run = sp.script
            intent_key = sp.intent_key
            resource_fp = sp.resource_fingerprint
            input_manifest = sp.input_manifest
            expected_artifacts = sp.expected_artifacts
            ledger = self.ledger_for(profile.name)
            profile_name = profile.name
            target_key_expected = target_key_for(profile)
        else:
            raise RunServiceError(
                "提交必须提供 approval_digest（来自预览），或由本地 Python/CLI 显式提供 plan/script",
                code="approval_required", kind="usage",
            )
        if enforce_approval and digest_to_use is None:
            raise RunServiceError("此入口要求提供 approval_digest", code="approval_required", kind="usage")

        artifacts_objs = [
            Artifact(name=a["name"], path_pattern=a["path_pattern"], description=a.get("description", ""))
            for a in expected_artifacts
        ]
        intent_obj = Intent(
            command=intent_command, workdir=workdir_to_run,
            input_manifest=dict(input_manifest), expected_artifacts=artifacts_objs,
        )
        actual_key = ledger.register_intent(intent_obj)
        if actual_key != intent_key:
            raise RunServiceError(
                f"预览记录中的 intent_key 不一致 ({intent_key} != {actual_key})，记录可能损坏",
                code="ledger_corrupt", kind="business",
            )

        attempt, created, status_code, info = ledger.claim_with_approval(
            intent_key, resource_fp,
            script_text=script_to_run,
            script_sha256=hashlib.sha256(script_to_run.encode("utf-8")).hexdigest(),
            approval_digest=digest_to_use,
            expected_action="submit",
            expected_target_key=target_key_expected,
        )

        if status_code == "approval_invalid":
            reason = (info or {}).get("reason", "审批凭据无效")
            raise RunServiceError(reason, code="approval_invalid", kind="usage", details={"state": "BLOCKED"})

        assert attempt is not None
        attempt_id = str(attempt.attempt_id)

        if status_code == "replayed":
            fresh = ledger.get_attempt(attempt_id) or attempt
            outcome = self._outcome_name(fresh.state)
            return _attempt_result(
                fresh, outcome=outcome,
                success=fresh.state in (AttemptState.QUEUED, AttemptState.RUNNING, AttemptState.SUCCEEDED, AttemptState.COMPLETED_UNVALIDATED, AttemptState.FINISHED_UNVERIFIED),
                message=f"该 approval_digest 已处理过（关联 attempt #{fresh.attempt_number}），未再次调用调度器。"
                        + (f" 当前原因: {fresh.reason}" if fresh.reason else ""),
                needs_reconcile=fresh.state in (AttemptState.SUBMISSION_PENDING, AttemptState.SUBMISSION_UNKNOWN, AttemptState.NEEDS_RECONCILE),
                warnings=["replayed_approval_digest"],
            )

        if not created:
            if status_code == "reused":
                return _attempt_result(
                    attempt, outcome="reused", success=True,
                    message=f"复用已有 attempt #{attempt.attempt_number}（{attempt.state.value}），未重复调用 sbatch",
                    warnings=[f"请求已合并到现有 attempt ({attempt.state.value})"],
                )
            needs_rec = attempt.state in (
                AttemptState.SUBMISSION_PENDING, AttemptState.SUBMISSION_UNKNOWN, AttemptState.NEEDS_RECONCILE,
            )
            reason = (info or {}).get("reason") or self._decision_message(attempt)
            data = _attempt_result(
                attempt, outcome="unknown" if needs_rec else "blocked",
                success=False, message=reason, needs_reconcile=needs_rec,
            )
            data["kind"] = "reconcile" if needs_rec else "business"
            if digest_to_use:
                ledger.note_approval_outcome(digest_to_use, "BLOCKED_PENDING" if needs_rec else "BLOCKED_UNCONSUMED", reason)
            return data

        if artifacts_objs:
            ledger.record_artifacts(attempt_id, artifacts_objs, replace=True)

        try:
            submitted_state, job_id, err_msg = self._execute_submit(
                profile_name, script_to_run, str(attempt.attempt_token), workdir_to_run, attempt_id
            )
        except SbatchRejected as exc:
            submitted_state, job_id, err_msg = AttemptState.REJECTED, None, str(exc)
        except (SbatchOutcomeUnknown, SSHBackendError) as exc:
            submitted_state, job_id, err_msg = AttemptState.SUBMISSION_UNKNOWN, None, str(exc)
        except LocalSlurmError as exc:
            # LocalBackend.sbatch 已把超时/解析异常包装成 SbatchOutcomeUnknown；其他 LocalSlurmError 也按未知保护
            submitted_state, job_id, err_msg = AttemptState.SUBMISSION_UNKNOWN, None, str(exc)
        except Exception as exc:
            logger.exception("提交过程中发生未分类异常")
            submitted_state, job_id, err_msg = AttemptState.SUBMISSION_UNKNOWN, None, f"{type(exc).__name__}: {exc}"

        if submitted_state == AttemptState.REJECTED:
            ledger.update_observation(
                attempt_id, AttemptState.REJECTED, reason=err_msg or "sbatch rejected",
                slurm_state=None, source=f"{caller}:submit",
            )
            fresh = ledger.get_attempt(attempt_id) or attempt
            data = _attempt_result(fresh, outcome="rejected", success=False, message=err_msg or "调度器明确拒绝")
            data["kind"] = "business"
            return data

        if job_id and str(job_id).isdigit():
            # 只有网关明确确认接受（QUEUED/RUNNING）才进入排队态。
            # 若 sbatch 返回了 job_id 但随后远端账本落盘失败（SUBMISSION_UNKNOWN 带 job_id），
            # 仍必须保持 SUBMISSION_UNKNOWN，保留 job_id 作为证据并等待对账，绝不能误判为已确认提交。
            confirmed = submitted_state in (AttemptState.QUEUED, AttemptState.RUNNING)
            final_st = submitted_state if confirmed else AttemptState.SUBMISSION_UNKNOWN
            ledger.update_observation(
                attempt_id, final_st,
                reason="sbatch accepted" if confirmed else (err_msg or "sbatch 返回 job_id 但提交结果尚未对账确认"),
                job_id=str(job_id),
                slurm_state=("PENDING" if final_st == AttemptState.QUEUED else "RUNNING") if confirmed else None,
                source=f"{caller}:submit",
            )
            fresh = ledger.get_attempt(attempt_id) or attempt
            if not confirmed:
                data = _attempt_result(
                    fresh, outcome="unknown", success=False,
                    message=(err_msg or "提交结果未确认") + f"（已获得候选 job_id={job_id}，请先 reconcile 核验，禁止重投）",
                    needs_reconcile=True,
                )
                data["kind"] = "reconcile"
                return data
            return _attempt_result(fresh, outcome="submitted", success=True, message=f"已提交到 Slurm，job_id={job_id}")

        msg = err_msg or "提交结果未知（可能已被调度器接受但响应丢失），请先对账，切勿换 token 重投"
        ledger.update_observation(
            attempt_id, AttemptState.SUBMISSION_UNKNOWN, reason=msg,
            job_id=str(job_id) if job_id else None, slurm_state=None, source=f"{caller}:submit",
        )
        fresh = ledger.get_attempt(attempt_id) or attempt
        data = _attempt_result(fresh, outcome="unknown", success=False, message=msg, needs_reconcile=True)
        data["kind"] = "reconcile"
        return data

    def _execute_submit(
        self, cluster: str, script_text: str, token: str, workdir: str, attempt_id: str
    ) -> tuple[AttemptState, Optional[str], Optional[str]]:
        gw = self.gateway_for(cluster)
        if isinstance(gw, SshDirectBackend) or getattr(gw, "supports_service_protocol", False):
            res = gw.submit(script_text, token, workdir=workdir, attempt_id=attempt_id)
            if res.success and res.job_id:
                return res.state, str(res.job_id), None
            if res.state == AttemptState.REJECTED:
                return AttemptState.REJECTED, None, res.error_message
            return AttemptState.SUBMISSION_UNKNOWN, res.job_id, res.error_message

        if isinstance(gw, FakeSlurmBackend):
            try:
                job_id = gw.sbatch(script_text, token)
                return (AttemptState.QUEUED, str(job_id), None) if job_id else (AttemptState.SUBMISSION_UNKNOWN, None, "sbatch returned no job_id")
            except SbatchRejected as exc:
                return AttemptState.REJECTED, None, str(exc)
            except SbatchOutcomeUnknown as exc:
                return AttemptState.SUBMISSION_UNKNOWN, None, str(exc)

        if isinstance(gw, SSHBackend):
            res = gw.submit(script_text, token)
            if res.success and res.job_id:
                return AttemptState.QUEUED, str(res.job_id), None
            if res.state == AttemptState.REJECTED:
                return AttemptState.REJECTED, None, res.error_message
            return AttemptState.SUBMISSION_UNKNOWN, res.job_id, res.error_message

        if hasattr(gw, "submit") and not isinstance(gw, SSHBackend):
            res = gw.submit(script_text, token)
            if isinstance(res, tuple):
                return AttemptState.QUEUED, str(res[0]), None
            if getattr(res, "success", False) and getattr(res, "job_id", None):
                return res.state, str(res.job_id), None
            st = getattr(res, "state", AttemptState.SUBMISSION_UNKNOWN)
            if st == AttemptState.REJECTED:
                return AttemptState.REJECTED, None, getattr(res, "error_message", None)
            return AttemptState.SUBMISSION_UNKNOWN, getattr(res, "job_id", None), getattr(res, "error_message", None)

        ledger = self.ledger_for(cluster)
        script_dir = ledger.db_path.parent / "scripts"
        script_dir.mkdir(parents=True, exist_ok=True)
        script_file = script_dir / f"{attempt_id}.slurm"
        script_file.write_text(script_text, encoding="utf-8", newline="\n")
        try:
            job_id = gw.sbatch(str(script_file), token, export_vars={"RL_ATTEMPT_ID": attempt_id})
        except TypeError:
            job_id = gw.sbatch(str(script_file), token)
        return (AttemptState.QUEUED, str(job_id), None) if job_id else (AttemptState.SUBMISSION_UNKNOWN, None, "no job_id")

    def _find_grant(self, digest: str, cluster: Optional[str]) -> tuple[Optional[dict], Optional[str]]:
        def _existing_ledger(name: str) -> Optional[SlurmJobManagerLedger]:
            if name in self._ledgers:
                return self._ledgers[name]
            path = self._db_path_override if self._db_path_override is not None else _default_ledger_path(name)
            if not Path(path).is_file():
                return None
            return self.ledger_for(name)

        if cluster is not None:
            ledger = _existing_ledger(cluster)
            info = ledger.get_approval_grant(digest) if ledger is not None else None
            if info is not None:
                return info, cluster
            for name in self.config().list_clusters():
                if name == cluster:
                    continue
                other_ledger = _existing_ledger(name)
                other = other_ledger.get_approval_grant(digest) if other_ledger is not None else None
                if other is not None:
                    return {"cluster_mismatch_grant": True, "actual_cluster": name}, name
            return None, None
        for name in self.config().list_clusters():
            ledger = _existing_ledger(name)
            info = ledger.get_approval_grant(digest) if ledger is not None else None
            if info is not None:
                return info, name
        return None, None

    @staticmethod
    def _plan_from_dict(data: Mapping[str, Any]) -> SubmissionPlan:
        allowed = SubmissionPlan.__dataclass_fields__.keys()
        kwargs = {k: v for k, v in data.items() if k in allowed}
        return SubmissionPlan(**kwargs)

    @staticmethod
    def _outcome_name(state: AttemptState) -> str:
        if state in (AttemptState.QUEUED, AttemptState.RUNNING):
            return "submitted"
        if state == AttemptState.REJECTED:
            return "rejected"
        if state in (AttemptState.SUBMISSION_UNKNOWN, AttemptState.SUBMISSION_PENDING):
            return "unknown"
        return "reused" if state in (AttemptState.SUCCEEDED, AttemptState.COMPLETED_UNVALIDATED) else "blocked"

    @staticmethod
    def _decision_message(attempt: Attempt) -> str:
        if attempt.state in (AttemptState.COMPLETED_UNVALIDATED, AttemptState.FINISHED_UNVERIFIED):
            return f"attempt 状态 {attempt.state.value}，请先进行产物验收（validate）"
        return f"attempt 当前状态 {attempt.state.value} 默认阻止重投，保留历史不覆盖"

    # ------------------------------------------------------------------
    # 查询与对账
    # ------------------------------------------------------------------

    def reconcile(
        self,
        target: Optional[str] = None,
        *,
        intent_key: Optional[str] = None,
        attempt_id: Optional[str] = None,
        token: Optional[str] = None,
        job_id: Optional[str] = None,
        cluster: Optional[str] = None,
    ) -> Dict[str, Any]:
        """按目标对账。

        若目标在本账本有记录，走完整证据融合对账并写回账本；
        若只是本账本未追踪的 job_id（例如其他 Agent 用裸 SSH 提交的作业），
        查询 Slurm 实时状态并标注 ``tracked_in_local_ledger=False``，绝不报 ``NOT_SUBMITTED``。
        """
        probe = target or attempt_id or token or job_id or intent_key
        if not probe or not str(probe).strip():
            raise RunServiceError("对账必须指定 attempt_id、token、job_id 或 intent_key", code="missing_target", kind="usage")
        probe = str(probe).strip()
        kind_hint = "job_id" if job_id else ("attempt_id" if attempt_id else ("token" if token else ("intent_key" if intent_key else None)))

        cluster_name, attempt, ledger, kind = self._locate_attempt(probe, cluster, kind_hint=kind_hint)

        if attempt is None:
            profile = self.get_profile(cluster_name or cluster, require_explicit=cluster is None)
            if kind == "job_id" or probe.isdigit():
                jid = job_id or (probe if probe.isdigit() else None)
                if not jid:
                    raise RunServiceError("未找到该记录且无法按 job_id 查询", code="not_found", kind="business")
                gw = self.gateway_for(profile.name)
                live = self._query_job_live(gw, str(jid), profile)
                live["tracked_in_local_ledger"] = False
                live["note"] = "本机账本中没有此作业记录（可能由裸 SSH/其他工具提交）；此处为 Slurm 查询结果"
                return live
            if profile.mode == "helper":
                gw = self.gateway_for(profile.name)
                try:
                    if _UUID_RE.match(probe) and (kind == "token" or (target is None and not attempt_id and not intent_key)):
                        rec = gw.reconcile(probe)
                        return {
                            "success": True, "tracked_in_local_ledger": False, "attempt_id": None,
                            "matched": rec.matched, "job_id": rec.job_id, "job_ids": rec.job_ids,
                            "state": rec.new_state.value if rec.new_state else "SUBMISSION_UNKNOWN",
                            "message": rec.message,
                        }
                    st = gw.get_attempt_state(probe)
                    return {
                        "success": True, "tracked_in_local_ledger": False, "attempt_id": probe,
                        "state": st.value if hasattr(st, "value") else str(st), "source": "remote_helper",
                        "message": "远端 helper 账本返回的记录（本机 SQLite 无此 attempt）",
                    }
                except SSHBackendError as exc:
                    raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc
            return {
                "success": False, "found": False, "tracked_in_local_ledger": False,
                "state": None, "message": f"本机账本中未找到 '{probe}'，且缺少可用于对账的原 token/workdir 信息",
                "kind": "business",
            }

        return self._reconcile_attempt(cluster_name, attempt, ledger)

    def _locate_attempt(
        self, probe: str, cluster: Optional[str], kind_hint: Optional[str] = None
    ) -> tuple[Optional[str], Optional[Attempt], Optional[SlurmJobManagerLedger], str]:
        candidates = [cluster] if cluster else self.config().list_clusters()
        is_intent = kind_hint == "intent_key" or (
            len(probe) == 16 and all(c in "0123456789abcdefABCDEF" for c in probe) and not probe.isdigit()
        )
        is_job = kind_hint == "job_id" or probe.isdigit()

        for name in candidates:
            ledger = self.ledger_for(name)
            att: Optional[Attempt] = None
            kind = kind_hint or "target"
            if kind_hint == "attempt_id":
                att, kind = ledger.get_attempt(probe), "attempt_id"
            elif kind_hint == "token":
                att, kind = ledger.reconciliation_lookup(probe), "token"
            elif kind_hint == "job_id":
                att, kind = ledger.find_attempt_by_job_id(probe), "job_id"
            elif kind_hint == "intent_key":
                hist = ledger.get_attempt_history(probe)
                att, kind = (hist[-1] if hist else None), "intent_key"
            else:
                if is_job:
                    att, kind = ledger.find_attempt_by_job_id(probe), "job_id"
                    if att is None and _UUID_RE.match(probe):
                        att, kind = (ledger.get_attempt(probe) or ledger.reconciliation_lookup(probe)), "attempt_id_or_token"
                elif _UUID_RE.match(probe):
                    att, kind = ledger.get_attempt(probe), "attempt_id"
                    if att is None:
                        att, kind = ledger.reconciliation_lookup(probe), "token"
                elif is_intent:
                    hist = ledger.get_attempt_history(probe)
                    att, kind = (hist[-1] if hist else None), "intent_key"
            if att is not None:
                return name, att, ledger, kind
        return (cluster or (candidates[0] if candidates else None)), None, None, kind_hint or "unknown"

    def _reconcile_attempt(self, cluster: str, attempt: Attempt, ledger: SlurmJobManagerLedger) -> Dict[str, Any]:
        gw = self.gateway_for(cluster)
        aid = str(attempt.attempt_id)
        token = str(attempt.attempt_token)
        workdir = ledger.get_intent_workdir(attempt.intent_key) or ""
        receipts: Dict[str, Optional[dict]] = {"exited": None, "started": None}

        try:
            if isinstance(gw, SshDirectBackend):
                res = gw.reconcile_detail(token, workdir=workdir, attempt_id=aid, job_id=attempt.job_id)
                receipts = res.get("receipts") or receipts
            elif isinstance(gw, FakeSlurmBackend):
                rec = gw.reconcile_by_token(token)
                res = self._from_recon_result(rec, gw)
                receipts = self._local_receipts(workdir, aid)
            elif isinstance(gw, SSHBackend):
                rec = gw.reconcile(token)
                res = {
                    "success": True, "matched": rec.matched, "job_id": rec.job_id,
                    "job_ids": rec.job_ids, "state": rec.new_state.value if rec.new_state else "SUBMISSION_UNKNOWN",
                    "slurm_state": None, "source": "helper_squeue", "message": rec.message,
                    "sacct": None,
                }
                receipts = self._helper_receipts(gw, workdir, aid)
                if rec.matched == 0 and attempt.job_id:
                    extra = self._helper_known_job_evidence(gw, str(attempt.job_id))
                    if extra.get("in_queue_job"):
                        j = extra["in_queue_job"]
                        slurm_st = str(j.get("slurm_state") or "").upper()
                        st_enum = _SLURM_TO_ATTEMPT.get(slurm_st, AttemptState.RUNNING)
                        res.update(
                            matched=1, job_id=str(attempt.job_id), job_ids=[str(attempt.job_id)],
                            state=st_enum.value, slurm_state=slurm_st, source="squeue_by_job_id",
                            message=f"按已知 job_id={attempt.job_id} 在实时队列确认状态 {slurm_st}",
                        )
                    elif extra.get("sacct"):
                        res["sacct"] = extra["sacct"]
            else:
                # LocalBackend 及其他仅提供 reconcile_by_token 的本地网关
                rec = gw.reconcile_by_token(token)
                res = self._from_recon_result(rec, gw)
                receipts = self._local_receipts(workdir, aid)
                if rec.matched == 0 and receipts.get("exited"):
                    ex = receipts["exited"]
                    ec_val = int(ex["exit_code"])
                    res.update(
                        job_id=ex["slurm_job_id"], exit_code=ec_val,
                        state="FINISHED_UNVERIFIED" if ec_val == 0 else "FAILED",
                        source="exit_receipt",
                        message=("从本机退出回执恢复：作业已结束（exit 0），等待产物验收" if ec_val == 0 else f"从本机退出回执确认非零退出码 exit_code={ec_val}"),
                    )
            if isinstance(gw, SshDirectBackend) and not res.get("matched") and attempt.job_id and not receipts.get("exited"):
                live_known = self._query_job_live(gw, str(attempt.job_id), self.get_profile(cluster, require_explicit=False))
                if live_known.get("found") and live_known.get("in_queue"):
                    res.update(
                        matched=1, job_id=str(attempt.job_id), job_ids=[str(attempt.job_id)],
                        state=live_known["state"], slurm_state=live_known.get("slurm_state"), source="squeue_by_job_id",
                        message=f"按已知 job_id={attempt.job_id} 在实时队列确认状态 {live_known.get('slurm_state')}",
                    )
        except SSHBackendError as exc:
            raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc
        except LocalSlurmError as exc:
            raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc

        matched = int(res.get("matched") or 0)
        exited = receipts.get("exited")
        message = str(res.get("message") or "")
        ok = False
        needs_rec = False
        final_job_id = attempt.job_id

        if matched > 1:
            ledger.update_observation(aid, AttemptState.NEEDS_RECONCILE, reason=message or f"token 匹配到 {matched} 个作业", source="reconcile")
            fresh = ledger.get_attempt(aid) or attempt
            final_job_id = fresh.job_id
            needs_rec, ok = True, False
        elif matched == 1:
            jid = str(res["job_id"])
            try:
                new_state = AttemptState(str(res.get("state") or "QUEUED"))
            except ValueError:
                new_state = AttemptState.RUNNING
            write_exit_code = None
            if exited and exited.get("slurm_job_id") == jid and exited.get("exit_code") is not None:
                write_exit_code = int(exited["exit_code"])
            ledger.update_observation(
                aid, new_state, reason=message, job_id=jid,
                exit_code=write_exit_code, slurm_state=res.get("slurm_state"), source="reconcile",
            )
            ok = new_state in (AttemptState.QUEUED, AttemptState.RUNNING)
            needs_rec = False
            final_job_id = jid
        else:
            # 队列 0 匹配：先看退出回执与回执中的 job_id（sacct 若 available 已在网关层返回）
            if exited and exited.get("slurm_job_id"):
                jid = str(exited["slurm_job_id"])
                if attempt.job_id is not None and attempt.job_id != jid:
                    message = f"退出回执 job_id={jid} 与账本 job_id={attempt.job_id} 冲突"
                    ledger.update_observation(aid, AttemptState.NEEDS_RECONCILE, reason=message, source="reconcile")
                    final_job_id = attempt.job_id
                    needs_rec, ok = True, False
                else:
                    ec = int(exited["exit_code"])
                    receipt_state = AttemptState.FINISHED_UNVERIFIED if ec == 0 else AttemptState.FAILED
                    ledger.update_observation(
                        aid, receipt_state,
                        reason=("作业已离开队列；从退出回执确认 exit 0，产物尚未验收" if ec == 0 else f"作业退出回执报告非零退出码 exit_code={ec}"),
                        job_id=jid, exit_code=ec, slurm_state="EXIT_RECEIPT", source="reconcile:receipt",
                    )
                    final_job_id = jid
                    if ec == 0:
                        needs_rec, ok = False, True
                        message = "已找到匹配的退出回执：进程退出码为 0（执行结束，仍需 validate 验收产物）。"
                    else:
                        needs_rec, ok = False, False
                        message = f"已找到匹配的退出回执：非零退出码 exit_code={ec}，作业执行失败。"
            elif (res.get("sacct") or {}).get("found") and res["sacct"].get("state"):
                sacct = res["sacct"]
                try:
                    new_state = AttemptState(str(sacct["state"]))
                except ValueError:
                    new_state = AttemptState.NEEDS_RECONCILE
                jid = str(sacct.get("job_id") or res.get("job_id") or attempt.job_id or "")
                ledger.update_observation(
                    aid, new_state, reason="通过 sacct 对账确认状态",
                    job_id=jid or None, exit_code=sacct.get("exit_code"),
                    slurm_state=sacct.get("slurm_state"), source="reconcile:sacct",
                )
                final_job_id = jid or attempt.job_id
                ok = new_state in (AttemptState.COMPLETED_UNVALIDATED, AttemptState.SUCCEEDED)
                needs_rec = new_state not in (AttemptState.COMPLETED_UNVALIDATED, AttemptState.SUCCEEDED, AttemptState.FINISHED_UNVERIFIED, AttemptState.FAILED, AttemptState.TIMEOUT, AttemptState.NODE_FAIL, AttemptState.CANCELLED, AttemptState.ARTIFACT_INVALID)
                if needs_rec:
                    message = f"sacct 返回未决/未识别状态 {new_state.value}，保留对账标记禁止重投"
            else:
                if attempt.job_id is not None and attempt.state in (AttemptState.QUEUED, AttemptState.RUNNING):
                    fallback_msg = (
                        f"已确认的 job_id={attempt.job_id} 不在当前队列，且无退出回执或可用 sacct（可能超过 MinJobAge 被清理）。"
                        "保留原 job_id，禁止重投；请检查远端输出目录或回执。"
                    )
                    ledger.update_observation(aid, AttemptState.NEEDS_RECONCILE, reason=fallback_msg, slurm_state="NOT_IN_QUEUE", source="reconcile")
                    message = fallback_msg
                else:
                    ledger.update_observation(aid, AttemptState.SUBMISSION_UNKNOWN, reason=message, slurm_state="NOT_IN_QUEUE", source="reconcile")
                    message = message or "未找到队列匹配或回执证据，状态仍为 SUBMISSION_UNKNOWN；禁止重投"
                needs_rec, ok = True, False

        fresh = ledger.get_attempt(aid) or attempt
        data = _attempt_result(
            fresh, outcome=self._outcome_name(fresh.state), success=ok, message=message,
            needs_reconcile=(fresh.state in (AttemptState.SUBMISSION_UNKNOWN, AttemptState.NEEDS_RECONCILE)),
        )
        data.update(
            tracked_in_local_ledger=True,
            matched=matched,
            job_ids=list(res.get("job_ids") or ([final_job_id] if final_job_id else [])),
            receipt_evidence={"exit": exited, "start": receipts.get("started")},
            cluster=cluster,
        )
        if data["needs_reconcile"]:
            data["kind"] = "reconcile"
        return data

    def _from_recon_result(self, rec: ReconciliationResult, gw: Any) -> Dict[str, Any]:
        slurm_state = None
        if rec.matched == 1 and rec.job_id:
            try:
                if hasattr(gw, "state_of"):
                    slurm_state = str(gw.state_of(rec.job_id))
            except Exception:
                slurm_state = None
        return {
            "success": True, "matched": rec.matched, "job_id": rec.job_id,
            "job_ids": rec.job_ids, "state": rec.new_state.value if rec.new_state else "SUBMISSION_UNKNOWN",
            "slurm_state": slurm_state, "source": "scheduler", "message": rec.message,
        }

    def _local_receipts(self, workdir: str, aid: str) -> Dict[str, Optional[dict]]:
        if not workdir or not aid:
            return {"exited": None, "started": None}
        base = Path(workdir) / ".runledger" / aid
        out: Dict[str, Optional[dict]] = {"exited": None, "started": None}
        for kind in ("exited", "started"):
            p = base / f"receipt.{kind}.json"
            if p.is_file():
                try:
                    data = json.loads(p.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                checked = validate_receipt_payload(data, expected_event=kind, expected_attempt_id=aid)
                if checked:
                    out[kind] = checked
        return out

    def _helper_receipts(self, gw: SSHBackend, workdir: str, aid: str) -> Dict[str, Optional[dict]]:
        if not workdir:
            return {"exited": None, "started": None}
        try:
            resp = gw._call_helper({"action": "receipt", "workdir": workdir, "attempt_id": aid}, timeout=gw.timeout_sec)
            return resp.get("receipts") or {"exited": None, "started": None}
        except SSHBackendError:
            return {"exited": None, "started": None}

    def _helper_known_job_evidence(self, gw: SSHBackend, job_id: str) -> Dict[str, Any]:
        out: Dict[str, Any] = {"in_queue_job": None, "sacct": None}
        try:
            raw = gw.squeue_by_job_id(job_id)
            for j in (raw.get("jobs") or []):
                if str(j.get("job_id")) == str(job_id):
                    out["in_queue_job"] = j
                    return out
        except SSHBackendError as exc:
            raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc
        try:
            sacct = gw.sacct_query(job_id)
            if sacct.get("found") and sacct.get("state"):
                raw_state = str(sacct.get("state") or "")
                mapped = (
                    AttemptState(raw_state.lower())
                    if raw_state.lower() in AttemptState._value2member_map_
                    else _SLURM_TO_ATTEMPT.get(raw_state.upper(), AttemptState.RUNNING)
                )
                raw_ec = sacct.get("exit_code")
                ec_int = None
                if raw_ec is not None:
                    try:
                        ec_int = int(str(raw_ec).split(":")[0])
                    except ValueError:
                        ec_int = None
                out["sacct"] = {
                    "found": True, "job_id": str(job_id), "state": mapped.value,
                    "exit_code": ec_int, "slurm_state": sacct.get("slurm_state") or raw_state.upper(),
                }
        except SSHBackendError as exc:
            raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc
        return out

    def _query_job_live(self, gw: Any, job_id: str, profile: Any) -> Dict[str, Any]:
        if isinstance(gw, SshDirectBackend):
            return gw.job_status(job_id)
        if isinstance(gw, FakeSlurmBackend):
            try:
                st = str(gw.state_of(job_id))
                return {"success": True, "found": True, "in_queue": True, "job_id": job_id, "state": st, "slurm_state": st, "source": "fake"}
            except Exception:
                return {"success": True, "found": False, "in_queue": False, "job_id": job_id, "state": None, "slurm_state": "NOT_FOUND", "message": "模拟队列中无此作业"}
        if isinstance(gw, SSHBackend):
            raw = gw.squeue_by_job_id(job_id)
            jobs = raw.get("jobs") or []
            if jobs:
                j = jobs[0]
                return {
                    "success": True, "found": True, "in_queue": True, "job_id": job_id,
                    "slurm_state": j.get("slurm_state"),
                    "state": _SLURM_TO_ATTEMPT.get(str(j.get("slurm_state") or "").upper(), AttemptState.RUNNING).value,
                    "name": j.get("name"), "partition": j.get("partition"), "comment": j.get("comment"),
                    "source": "helper_squeue",
                }
            sacct_resp = gw.sacct_query(job_id)
            if sacct_resp.get("found") and sacct_resp.get("state"):
                raw_st = str(sacct_resp.get("state") or "")
                mapped_st = raw_st.lower() if raw_st.lower() in AttemptState._value2member_map_ else _SLURM_TO_ATTEMPT.get(raw_st.upper(), AttemptState.RUNNING).value
                raw_ec = sacct_resp.get("exit_code")
                try:
                    ec_val = int(str(raw_ec).split(":")[0]) if raw_ec is not None else None
                except ValueError:
                    ec_val = None
                return {
                    "success": True, "found": True, "in_queue": False, "job_id": job_id,
                    "slurm_state": raw_st.upper(), "state": mapped_st, "exit_code": ec_val,
                    "source": "helper_sacct",
                }
            return {
                "success": True, "found": False, "in_queue": False, "job_id": job_id, "state": None, "slurm_state": "NOT_FOUND",
                "message": "该 job_id 不在实时队列中；无可靠终态证据（可能已结束被清理，或 ID 不存在），不能推断成功/失败",
            }
        recs = gw.squeue()
        for r in recs:
            if str(r.job_id) == job_id:
                mapped_st = _SLURM_TO_ATTEMPT.get(str(r.slurm_state).upper(), AttemptState.RUNNING).value
                return {"success": True, "found": True, "in_queue": True, "job_id": job_id, "slurm_state": r.slurm_state, "state": mapped_st, "source": "local_squeue"}
        return {"success": True, "found": False, "in_queue": False, "job_id": job_id, "state": None, "slurm_state": "NOT_FOUND", "message": "本机队列中无此作业"}

    def status(self, target: str, *, cluster: Optional[str] = None) -> Dict[str, Any]:
        """查询目标状态：区分 本机账本 attempt / 本账本未追踪的实时 Slurm 作业。"""
        if not target or not str(target).strip():
            raise RunServiceError("status 需要非空 target", code="missing_target", kind="usage")
        probe = str(target).strip()
        cluster_name, attempt, ledger, kind = self._locate_attempt(probe, cluster)
        if attempt is not None:
            data = _serialize_attempt(attempt)
            data.update(
                tracked_in_local_ledger=True,
                cluster=cluster_name,
                resolution="attempt_id" if kind in ("attempt_id", "attempt_id_or_token") else kind,
                expected_artifacts=ledger.get_artifacts(str(attempt.attempt_id)) if ledger else [],
            )
            if attempt.job_id:
                try:
                    gw = self.gateway_for(cluster_name)
                    profile = self.get_profile(cluster_name, require_explicit=False)
                    data["live_slurm"] = self._query_job_live(gw, str(attempt.job_id), profile)
                    live = data["live_slurm"]
                    if live.get("success") and live.get("slurm_state"):
                        data["live_slurm_state"] = live["slurm_state"]
                except Exception as exc:
                    data["live_slurm"] = {"error": str(exc), "available": False}
            data.setdefault("slurm_state", getattr(attempt, "slurm_state", None))
            return data

        if probe.isdigit():
            profile = self.get_profile(cluster, require_explicit=False)
            gw = self.gateway_for(profile.name)
            try:
                live = self._query_job_live(gw, probe, profile)
            except Exception as exc:
                raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc
            if live.get("success") is False:
                raise RunServiceError(str(live.get("error") or "实时队列查询失败"), code="query_failed", kind="transport")
            live.update(tracked_in_local_ledger=False, cluster=profile.name, resolution="job_id")
            return live

        if _UUID_RE.match(probe):
            try:
                profile = self.get_profile(cluster, require_explicit=False)
                if profile.mode == "helper":
                    gw = self.gateway_for(profile.name)
                    st = gw.get_attempt_state(probe)
                    return {
                        "tracked_in_local_ledger": False, "attempt_id": probe,
                        "state": st.value if hasattr(st, "value") else str(st),
                        "resolution": "remote_helper_attempt", "cluster": profile.name,
                        "note": "来自远端 helper 账本（本机账本未追踪）",
                    }
            except Exception as exc:
                raise RunServiceError(str(exc), code="query_failed", kind="transport") from exc

        return {
            "tracked_in_local_ledger": False, "target": probe, "found": False, "state": None,
            "message": f"本机账本中未找到 '{probe}'（若它是裸 SSH 提交的作业，请直接用 job_id 查询）",
        }

    def list_jobs(self, *, cluster: Optional[str] = None, limit: int = 50) -> List[Dict[str, Any]]:
        """列出调度器当前实时队列中的作业（含非 RunLedger/裸 SSH 提交的作业）。"""
        profile = self.get_profile(cluster, require_explicit=False)
        gw = self.gateway_for(profile.name)
        try:
            if isinstance(gw, SshDirectBackend):
                raw_jobs = gw.squeue_raw(limit=0)
            elif isinstance(gw, SSHBackend):
                resp = gw._call_helper({"action": "squeue"}, timeout=gw.timeout_sec)
                raw_jobs = []
                for j in (resp.get("jobs") or []):
                    comment = j.get("comment")
                    raw_jobs.append({
                        "job_id": str(j.get("job_id")), "state": j.get("slurm_state"), "slurm_state": j.get("slurm_state"),
                        "name": j.get("name"), "partition": j.get("partition"), "user": j.get("user"),
                        "reason": j.get("reason"), "comment": comment,
                        "start_time": j.get("start_time"), "end_time": j.get("end_time"), "submit_time": j.get("submit_time"),
                        "attempt_token": comment[3:] if comment and comment.startswith("rl:") else None,
                        "managed_by_runledger": bool(comment and comment.startswith("rl:")),
                    })
            else:
                raw_jobs = []
                for r in gw.squeue():
                    raw_jobs.append({
                        "job_id": str(r.job_id), "state": str(r.slurm_state), "slurm_state": str(r.slurm_state),
                        "name": r.name, "partition": r.partition, "comment": r.comment, "reason": r.reason,
                        "start_time": r.start_time.isoformat() if r.start_time and hasattr(r.start_time, "isoformat") else r.start_time,
                        "end_time": r.end_time.isoformat() if r.end_time and hasattr(r.end_time, "isoformat") else r.end_time,
                        "submit_time": r.submit_time.isoformat() if r.submit_time and hasattr(r.submit_time, "isoformat") else r.submit_time,
                        "attempt_token": r.comment[3:] if r.comment and r.comment.startswith("rl:") else None,
                        "managed_by_runledger": bool(r.comment and r.comment.startswith("rl:")),
                    })
        except Exception as exc:
            raise RunServiceError(f"队列查询失败: {exc}", code="query_failed", kind="transport") from exc

        ledger = self.ledger_for(profile.name)
        for j in raw_jobs:
            tracked = ledger.find_attempt_by_job_id(str(j["job_id"])) if j.get("job_id") else None
            j["tracked_in_local_ledger"] = tracked is not None
            j["attempt_id"] = str(tracked.attempt_id) if tracked is not None else None
            comment = str(j.get("comment") or "")
            token_part = comment[3:] if comment.startswith("rl:") else ""
            if _UUID_RE.match(token_part):
                j["attempt_token"] = token_part
                j["managed_by_runledger"] = True
            else:
                j["attempt_token"] = None
                j["managed_by_runledger"] = False
        if limit and limit > 0:
            return raw_jobs[:limit]
        return raw_jobs

    def preview_cancel(self, job_id: str, *, cluster: Optional[str] = None, ttl_sec: Optional[float] = None) -> Dict[str, Any]:
        jid = str(job_id or "").strip()
        if not jid.isdigit():
            raise RunServiceError("job_id 必须为数字字符串", code="invalid_argument", kind="usage")
        profile = self.get_profile(cluster, require_explicit=True)
        digest = secrets.token_hex(16)
        ledger = self.ledger_for(profile.name)
        ttl = float(ttl_sec) if ttl_sec is not None else float(profile.approval_ttl_sec or DEFAULT_GRANT_TTL_SEC)
        ledger.store_approval_grant(
            digest=digest, cluster=profile.name, action="cancel",
            target_key=target_key_for(profile), spec={"kind": "cancel", "job_id": jid}, ttl_sec=ttl,
        )
        return {
            "success": True,
            "preview": {
                "action": "cancel", "cluster": profile.name, "job_id": jid,
                "digest": digest, "approval_digest": digest, "expires_in_sec": ttl,
                "warning": "This is a preview only. Cancel requires explicit user approval.",
            },
        }

    def cancel(
        self,
        job_id: Optional[str] = None,
        *,
        target: Optional[str] = None,
        approval_digest: Optional[str] = None,
        cluster: Optional[str] = None,
        caller: str = "api",
        enforce_approval: bool = False,
    ) -> Dict[str, Any]:
        jid: Optional[str] = str(job_id).strip() if job_id is not None else None
        digest_to_consume: Optional[str] = None
        profile_name: Optional[str] = None

        if approval_digest is not None:
            if not isinstance(approval_digest, str) or not _HEX32_RE.match(approval_digest.strip()):
                raise RunServiceError("approval_digest 格式无效", code="approval_invalid", kind="usage")
            digest_to_consume = approval_digest.strip()
            grant_info, found_cluster = self._find_grant(digest_to_consume, cluster)
            if grant_info and grant_info.get("cluster_mismatch_grant"):
                raise RunServiceError(
                    f"取消 approval_digest 属于集群 '{grant_info['actual_cluster']}'，不能用于集群 '{cluster}'",
                    code="approval_cluster_mismatch", kind="usage",
                    details={"expected_cluster": grant_info["actual_cluster"], "requested_cluster": cluster},
                )
            if grant_info is None or grant_info["action"] != "cancel":
                raise RunServiceError("取消审批 digest 不存在或用途不符", code="approval_invalid", kind="usage")
            jid_from_grant = str(grant_info["spec"].get("job_id") or "")
            if jid is not None and jid != jid_from_grant:
                raise RunServiceError("job_id 与 approval_digest 绑定的取消目标不一致", code="approval_mismatch", kind="usage")
            jid = jid_from_grant
            profile_name = found_cluster
            grant_tkey = grant_info["target_key"]
        elif jid or target:
            if jid is None and target is not None:
                t = str(target).strip()
                if t.isdigit():
                    jid = t
                else:
                    cn, att, _, _ = self._locate_attempt(t, cluster)
                    if att and att.job_id:
                        jid, cluster = att.job_id, (cluster or cn)
            profile = self.get_profile(cluster, require_explicit=False)
            profile_name = profile.name
            grant_tkey = target_key_for(profile)
        else:
            raise RunServiceError("取消需要 job_id 或 approval_digest", code="missing_target", kind="usage")

        if not jid or not jid.isdigit():
            raise RunServiceError(f"无效的 job_id: {jid!r}（取消必须指定数字 job_id 或有效取消凭据）", code="invalid_argument", kind="usage")
        if enforce_approval and digest_to_consume is None:
            raise RunServiceError("取消必须提供 preview_cancel 生成的 approval_digest", code="approval_required", kind="usage")

        assert profile_name is not None
        profile = self.get_profile(profile_name, require_explicit=False)
        if grant_tkey != target_key_for(profile):
            raise RunServiceError("集群连接配置已变化，拒绝执行旧取消授权", code="target_changed", kind="usage")

        gw = self.gateway_for(profile_name)
        ledger = self.ledger_for(profile_name)
        linked_attempt = ledger.find_attempt_by_job_id(jid)

        try:
            if isinstance(gw, SshDirectBackend):
                res = gw.cancel_checked(jid)
            else:
                res = self._fallback_cancel(gw, jid)
        except Exception as exc:
            res = {
                "success": False, "cancel_requested": None, "confirmed": False, "job_id": jid,
                "error": f"取消请求传输异常（结果未知，请查询确认）: {exc}", "code": "cancel_unknown",
            }

        confirmed = bool(res.get("confirmed"))
        cancel_requested = res.get("cancel_requested")
        if digest_to_consume and (cancel_requested or confirmed):
            with _get_db_connection(ledger.db_path, immediate=True) as conn:
                conn.execute(
                    "UPDATE approval_grants SET consumed_at = COALESCE(consumed_at, ?), status = 'CANCEL_CONSUMED', "
                    "attempt_id = ?, last_error = ? WHERE digest = ?",
                    (self._clock(), str(linked_attempt.attempt_id) if linked_attempt else None,
                     None if confirmed else "cancel_requested_pending_confirmation", digest_to_consume),
                )

        final_state_str = res.get("state")
        if linked_attempt is not None and confirmed:
            ledger.update_observation(
                str(linked_attempt.attempt_id), AttemptState.CANCELLED,
                reason=f"取消经调度器确认 ({caller})", source=f"{caller}:cancel",
            )
        elif linked_attempt is not None and cancel_requested is False and res.get("code") == "not_active" and res.get("state"):
            try:
                st = AttemptState(str(res["state"]))
                if st in (AttemptState.COMPLETED_UNVALIDATED, AttemptState.FAILED, AttemptState.TIMEOUT, AttemptState.CANCELLED):
                    ledger.update_observation(str(linked_attempt.attempt_id), st, reason=res.get("message"), source=f"{caller}:observe")
                    final_state_str = st.value
            except ValueError:
                pass

        out = {
            "success": bool(res.get("success", False)),
            "job_id": jid,
            "cancel_requested": bool(cancel_requested) if cancel_requested is not None else None,
            "confirmed": confirmed,
            "state": final_state_str,
            "attempt_id": str(linked_attempt.attempt_id) if linked_attempt else None,
            "tracked_in_local_ledger": linked_attempt is not None,
            "message": res.get("message") or res.get("error") or "",
        }
        if not out["success"]:
            out["error"] = res.get("code") or "cancel_failed"
            out["kind"] = "reconcile" if out.get("error") == "cancel_unknown" else "business"
        return out

    @staticmethod
    def _fallback_cancel(gw: Any, job_id: str) -> Dict[str, Any]:
        try:
            ok = gw.scancel(job_id)
        except Exception as exc:
            return {"success": False, "cancel_requested": None, "confirmed": False, "state": None,
                    "error": str(exc), "code": "cancel_unknown"}
        return {
            "success": bool(ok), "cancel_requested": bool(ok), "confirmed": bool(ok),
            "job_id": job_id, "state": "CANCELLED" if ok else None,
            "message": "已取消" if ok else "取消未生效",
        }

    # ------------------------------------------------------------------
    # 通用产物验收与分层自检
    # ------------------------------------------------------------------

    def validate(self, target: str, *, cluster: Optional[str] = None) -> Dict[str, Any]:
        """对指定 attempt 的 expected_artifacts 执行通用检查，并更新生命周期状态。"""
        cluster_name, attempt, ledger, _ = self._locate_attempt(target, cluster)
        if attempt is None or ledger is None or cluster_name is None:
            raise RunServiceError(f"本机账本中未找到 attempt: {target}", code="not_found", kind="business")
        aid = str(attempt.attempt_id)

        # 执行失败 / 非零退出码优先于文件存在性：半成品文件存在不代表作业成功。
        failed_states = {
            AttemptState.FAILED, AttemptState.TIMEOUT, AttemptState.NODE_FAIL,
            AttemptState.CANCELLED, AttemptState.REJECTED, AttemptState.LOST,
        }
        nonzero_exit = attempt.exit_code is not None and int(attempt.exit_code) != 0
        if attempt.state in failed_states or nonzero_exit:
            return {
                "attempt_id": aid, "job_id": attempt.job_id, "state": attempt.state.value,
                "validated": False, "artifact_state": "EXECUTION_FAILED",
                "exit_code": attempt.exit_code,
                "message": (
                    f"作业执行未成功（state={attempt.state.value}, exit_code={attempt.exit_code}），"
                    "即使残留同名产物文件也不能判为成功"
                ),
                "artifacts": ledger.get_artifacts(aid),
            }

        arts = ledger.get_artifacts(aid)
        if not arts:
            return {
                "attempt_id": aid, "job_id": attempt.job_id, "state": attempt.state.value,
                "validated": True, "artifact_state": "NONE_DECLARED",
                "message": "该 attempt 未声明 expected_artifacts；调度器状态为 " + attempt.state.value,
            }

        if attempt.state in (AttemptState.QUEUED, AttemptState.RUNNING, AttemptState.SUBMISSION_PENDING):
            try:
                self.reconcile(attempt_id=aid, cluster=cluster_name)
                attempt = ledger.get_attempt(aid) or attempt
            except RunServiceError:
                pass
            if attempt.state in (AttemptState.QUEUED, AttemptState.RUNNING, AttemptState.SUBMISSION_PENDING, AttemptState.SUBMISSION_UNKNOWN):
                return {
                    "attempt_id": aid, "job_id": attempt.job_id, "state": attempt.state.value,
                    "validated": False, "artifact_state": "PENDING_EXECUTION",
                    "message": f"作业当前状态为 {attempt.state.value}，尚未完成执行，暂不判定产物有效性",
                    "artifacts": arts,
                }

        workdir = ledger.get_intent_workdir(attempt.intent_key) or ""
        gw = self.gateway_for(cluster_name)
        try:
            if isinstance(gw, SshDirectBackend):
                raw = gw.check_artifacts(workdir, [{"name": a["name"], "path_pattern": a["path_pattern"]} for a in arts])
                results = raw["results"]
            elif isinstance(gw, SSHBackend):
                raw = gw._call_helper(
                    {
                        "action": "artifacts", "workdir": workdir,
                        "checks": [{"name": a["name"], "path_pattern": a["path_pattern"]} for a in arts],
                    },
                    timeout=max(gw.timeout_sec, 60),
                )
                results = raw.get("results") or []
            else:
                results = self._check_local_artifacts(workdir, arts)
        except (SSHBackendError, LocalSlurmError, OSError) as exc:
            raise RunServiceError(f"产物检查执行失败（未改动验收状态）: {exc}", code="validate_failed", kind="transport") from exc

        by_name = {r["name"]: r for r in results}
        all_valid = True
        for a in arts:
            r = by_name.get(a["name"], {"state": "INVALID", "error": "checker 未返回结果"})
            mapped = {
                "VALID": ArtifactValidationState.VALID,
                "INVALID": ArtifactValidationState.INVALID,
                "LOST": ArtifactValidationState.LOST,
            }.get(r["state"], ArtifactValidationState.INVALID)
            ledger.update_artifact_validation(aid, a["name"], mapped, r.get("error"))
            if mapped != ArtifactValidationState.VALID:
                all_valid = False

        if all_valid:
            final_state = ledger.update_observation(aid, AttemptState.SUCCEEDED, reason="所有声明产物通过通用验收", source="validate")
        else:
            final_state = ledger.update_observation(aid, AttemptState.ARTIFACT_INVALID, reason="存在缺失或未通过验收的产物", source="validate")
        fresh = ledger.get_attempt(aid)
        return {
            "attempt_id": aid, "job_id": fresh.job_id if fresh else attempt.job_id,
            "state": (fresh.state if fresh else attempt.state).value, "previous_state": attempt.state.value,
            "validated": True, "artifact_state": "VALID" if all_valid else "INVALID",
            "artifacts": ledger.get_artifacts(aid),
            "message": "所有产物验收通过" if all_valid else "部分产物缺失或无效；Slurm 完成不等于科学结果有效",
        }

    @staticmethod
    def _check_local_artifacts(workdir: str, arts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        root = Path(workdir)
        out = []
        for a in arts:
            pattern = a["path_pattern"]
            if not root.is_dir():
                out.append({"name": a["name"], "state": "LOST", "error": f"workdir 不存在或不是目录: {workdir}"})
                continue
            try:
                matches = list(root.glob(pattern))
            except (ValueError, OSError) as exc:
                out.append({"name": a["name"], "state": "INVALID", "error": f"非法 glob: {exc}"})
                continue
            if not matches:
                out.append({"name": a["name"], "state": "LOST", "error": f"未找到匹配 {pattern} 的文件"})
            elif all(m.is_file() and m.stat().st_size == 0 for m in matches):
                out.append({"name": a["name"], "state": "INVALID", "error": "匹配文件全部为空"})
            else:
                out.append({"name": a["name"], "state": "VALID", "error": None})
        return out

    def doctor(self, *, cluster: Optional[str] = None, verify_remote: bool = True) -> Dict[str, Any]:
        """分层自检：本地配置 → 当前进程加载 → 远端连接/工具 → 调度器准入（不擅自试投）。"""
        try:
            profile = self.get_profile(cluster, require_explicit=False)
        except RunServiceError as exc:
            return {
                "ok": False, "layer": "local_config", "error": exc.message, "error_code": exc.code,
                "local_config": {"ok": False}, "remote_verification": "not_requested",
                "scheduler_acceptance": "not_observed",
            }
        cfg = self.config()
        ledger_db_path = (
            str(self._db_path_override)
            if self._db_path_override is not None
            else str(_default_ledger_path(profile.name))
        )
        report: Dict[str, Any] = {
            "cluster": profile.name,
            "local_config": {
                "ok": True, "config_path": str(cfg._config_path) if cfg._config_path else None,
                "host": profile.host, "user": profile.user, "port": profile.port,
                "mode": profile.mode, "strict_host_key": profile.strict_host_key,
                "default_partition": getattr(profile, "default_partition", None),
                "default_account": getattr(profile, "account", None),
            },
            "process_loaded": {
                "package_version": _package_version(),
                "service_pid": os.getpid(),
                "ledger_db": ledger_db_path,
            },
            "local_config_ok": True,
            "remote_verification": "not_requested",
            "scheduler_acceptance": "not_observed",
            "ok": True,
            "note": (
                "仅验证了本地配置可解析（未连接远端）"
                if not verify_remote
                else "远端 SSH 与 Slurm 工具可达性已检查；scheduler_acceptance 未经试投不会确认"
            ),
        }
        if not verify_remote:
            return report
        gw = self.gateway_for(profile.name)
        try:
            if isinstance(gw, SshDirectBackend):
                pong = gw.ping()
                report["remote_verification"] = pong
                report["sacct_available"] = bool(pong.get("sacct_available"))
                report["ok"] = bool(pong.get("success") and pong.get("sbatch_present") and pong.get("squeue_present"))
                if not pong.get("sbatch_present"):
                    report["warning"] = "SSH 可连接，但远端 PATH 中未找到 sbatch；无法在此登录环境提交"
            elif isinstance(gw, SSHBackend):
                pong = gw._call_helper({"action": "ping"}, timeout=min(gw.timeout_sec, 10))
                report["remote_verification"] = pong
                try:
                    report["sacct_available"] = bool(gw.sacct_available())
                except Exception:
                    report["sacct_available"] = False
                report["ok"] = bool(pong.get("success") and pong.get("pong"))
            else:
                report["remote_verification"] = {"mode": type(gw).__name__, "available": True}
                report["ok"] = True
        except Exception as exc:
            report["remote_verification"] = {"ok": False, "error": str(exc)}
            report["ok"] = False
        return report


def _package_version() -> str:
    from . import __version__
    return __version__

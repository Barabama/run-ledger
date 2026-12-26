"""统一提交计划编译（``SubmissionPlan``）。

Python SDK、CLI（含 dry-run）与 MCP 预览全部调用这里的同一编译函数。
编译阶段 **不连接 SSH、不访问调度器、不写作业账本、不创建任何 attempt**；
诊断信息明确区分：本地配置 → 进程加载 → 远端核实 → 调度器准入 四个层次。
"""

from __future__ import annotations

import hashlib
import json
import os
import posixpath
import shlex
import tomllib
from dataclasses import asdict, dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Mapping, Optional

from .config import Config, ConfigError, get_config
from .errors import PlanError
from .models import Artifact, Intent, ResourceSpec
from .receipts import (
    parse_sbatch_directives,
    posixpath_join,
    split_script,
    wrap_script,
)

PLAN_VERSION = 1
_RESERVED_DIRECTIVES = frozenset({"wrap"})


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def target_key_for(cluster_cfg: Any) -> str:
    """集群实际目标（host/user/port/模式/helper/身份文件路径）的不可变绑定键。"""
    payload = {
        "name": cluster_cfg.name,
        "host": cluster_cfg.host,
        "user": cluster_cfg.user,
        "port": cluster_cfg.port,
        "mode": getattr(cluster_cfg, "mode", "ssh"),
        "identity_file": os.path.expanduser(cluster_cfg.identity_file) if cluster_cfg.identity_file else None,
        "helper_command": cluster_cfg.helper_command,
        "ledger_path": cluster_cfg.ledger_path,
    }
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def _resource_spec_from_mapping(data: Mapping[str, Any]) -> ResourceSpec:
    clean: dict[str, Any] = {}
    for key, value in data.items():
        if isinstance(value, dict):
            raise PlanError(f"资源字段 {key} 不能是嵌套表")
        clean[key] = value
    try:
        return ResourceSpec(**clean)
    except (TypeError, ValueError) as exc:
        raise PlanError(f"资源配置无效: {exc}") from exc


def _parse_artifacts(raw: Any) -> List[Artifact]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise PlanError("expected_artifacts 必须是列表")
    artifacts: List[Artifact] = []
    seen: set[str] = set()
    for item in raw:
        if isinstance(item, Artifact):
            art = item
        elif isinstance(item, Mapping):
            path = item.get("path_pattern", item.get("path"))
            name = item.get("name") or (posixpath.basename(str(path)) if path else None)
            if not name or not path:
                raise PlanError(f"产物条目缺少 name/path: {item!r}")
            art = Artifact(name=str(name), path_pattern=str(path), description=str(item.get("description", "")))
        else:
            raise PlanError(f"非法的产物条目: {item!r}")
        if art.name in seen:
            raise PlanError(f"产物名称重复: {art.name}")
        seen.add(art.name)
        artifacts.append(art)
    return artifacts


def _script_from_command(
    command: Any,
    workdir: str,
    resources: ResourceSpec,
    env_setup: Optional[List[str]] = None,
) -> str:
    if isinstance(command, list):
        if not all(isinstance(part, str) and part for part in command):
            raise PlanError("intent.command 列表必须是非空字符串元素")
        command_str = shlex.join(command)
    elif isinstance(command, str):
        command_str = command.strip()
    else:
        raise PlanError("intent.command 必须是非空字符串或字符串列表")
    if not command_str:
        raise PlanError("intent.command 不能为空")

    directives = [
        "#!/bin/bash",
        f"#SBATCH --job-name={resources.job_name or 'runledger-job'}",
        f"#SBATCH --output={posixpath_join(workdir, 'runledger-%j.out')}",
        f"#SBATCH --error={posixpath_join(workdir, 'runledger-%j.err')}",
    ]
    flags = resources.to_sbatch_flags()
    seen_keys = {"job-name", "output", "error"}
    for flag in flags:
        key = flag.lstrip("-").split("=", 1)[0]
        if key in seen_keys:
            continue
        seen_keys.add(key)
        directives.append(f"#SBATCH {flag}")
    body_lines = [
        "set -euo pipefail",
        *(env_setup or []),
        f"cd {shlex.quote(workdir)}",
        f"bash -lc {shlex.quote(command_str)}",
    ]
    return "\n".join(directives) + "\n\n" + "\n".join(body_lines) + "\n"


def _resolve_workdir(script: str, explicit_workdir: Optional[str]) -> str:
    directives, _ = split_script(script)
    opts = parse_sbatch_directives(directives)
    script_chdir = opts.get("chdir") or opts.get("D")
    chosen = explicit_workdir or script_chdir
    if not chosen or not str(chosen).strip():
        raise PlanError(
            "无法确定远端工作目录 workdir：请在规格中设置 intent.workdir、"
            "在脚本中写 #SBATCH --chdir=... 或显式传入 workdir"
        )
    chosen_norm = posixpath.normpath(str(chosen))
    if not PurePosixPath(chosen_norm).is_absolute():
        raise PlanError(f"workdir 必须是远端绝对 POSIX 路径，实际为 {chosen!r}")
    if script_chdir and posixpath.normpath(script_chdir) != chosen_norm:
        raise PlanError(f"workdir={chosen_norm} 与脚本 --chdir={script_chdir} 冲突")
    return chosen_norm


@dataclass(frozen=True)
class SubmissionPlan:
    """不可变的规范化提交计划（可直接 JSON 序列化）。"""

    plan_version: int
    cluster: str
    mode: str
    target_key: str
    target_summary: Dict[str, Any]
    workdir: str
    intent_key: str
    identity_scope: str  # "command" | "script"
    command: Optional[str]
    input_manifest: Dict[str, str]
    resources: Dict[str, Any]
    resource_fingerprint: str
    expected_artifacts: List[Dict[str, Any]]
    original_script_sha256: str
    script: str  # 实际交给 sbatch 的最终脚本（已含回执 wrapper）
    script_sha256: str
    guarantees: Dict[str, str]
    diagnostics: Dict[str, Any]

    @property
    def plan_hash(self) -> str:
        """计划内容摘要（不含 plan_hash 自身，也不含凭据）。"""
        payload = {
            "plan_version": self.plan_version,
            "cluster": self.cluster,
            "mode": self.mode,
            "target_key": self.target_key,
            "workdir": self.workdir,
            "intent_key": self.intent_key,
            "identity_scope": self.identity_scope,
            "resource_fingerprint": self.resource_fingerprint,
            "expected_artifacts": self.expected_artifacts,
            "script_sha256": self.script_sha256,
        }
        return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()

    def to_dict(self, *, include_script: bool = True) -> Dict[str, Any]:
        data = asdict(self)
        data["plan_hash"] = self.plan_hash
        if not include_script:
            data.pop("script", None)
        return data

    @classmethod
    def from_script(
        cls,
        job_script: str,
        *,
        cluster: Optional[str] = None,
        workdir: Optional[str] = None,
        resources: Optional[ResourceSpec | Mapping[str, Any]] = None,
        command: Optional[str] = None,
        input_manifest: Optional[Mapping[str, str]] = None,
        expected_artifacts: Optional[List[Any]] = None,
        env_setup: Optional[List[str]] = None,
        config: Optional[Config] = None,
        require_explicit_cluster: bool = True,
    ) -> "SubmissionPlan":
        cfg = config or get_config()
        try:
            profile = cfg.get_cluster(cluster, require_explicit=require_explicit_cluster)
        except ConfigError as exc:
            raise PlanError(str(exc), code="config_error") from exc

        if profile.allowed_workdir_root is not None or workdir is not None:
            # workdir 会在下方校验；若调用方给的工作目录不在集群允许根目录下则拒绝
            pass
        try:
            resolved_workdir = _resolve_workdir(job_script, workdir)
        except ValueError as exc:
            raise PlanError(str(exc)) from exc

        if profile.allowed_workdir_root is not None:
            root = posixpath.normpath(profile.allowed_workdir_root)
            if resolved_workdir != root and not resolved_workdir.startswith(root.rstrip("/") + "/"):
                raise PlanError(
                    f"workdir {resolved_workdir} 超出集群 {profile.name} 配置的允许根目录 {root}",
                    code="workdir_policy",
                )

        if resources is None:
            directives, _ = split_script(job_script)
            opts = parse_sbatch_directives(directives)
            resource_spec = _resource_spec_from_directives(opts)
        elif isinstance(resources, ResourceSpec):
            resource_spec = resources
        else:
            resource_spec = _resource_spec_from_mapping(resources)

        directives, _ = split_script(job_script)
        opts = parse_sbatch_directives(directives)
        for opt, field_value in (("partition", resource_spec.partition), ("account", resource_spec.account)):
            if opt in opts and field_value and opts[opt] and opts[opt] != str(field_value):
                raise PlanError(f"脚本 --{opt}={opts[opt]} 与 resources.{opt}={field_value} 不一致")

        try:
            final_script = wrap_script(job_script, resolved_workdir)
        except ValueError as exc:
            raise PlanError(str(exc)) from exc

        arts = _parse_artifacts(expected_artifacts)
        manifest = {str(k): str(v) for k, v in (input_manifest or {}).items()}
        orig_sha = hashlib.sha256(job_script.replace("\r\n", "\n").encode("utf-8")).hexdigest()

        # 身份范围：显式给 command 或 input_manifest 时使用逻辑意图；纯裸脚本按规范化脚本内容判重。
        identity_scope = "command" if (command and command.strip()) else "script"
        effective_command = command.strip() if (command and command.strip()) else final_script
        intent = Intent(
            command=effective_command,
            workdir=resolved_workdir,
            input_manifest=manifest,
            expected_artifacts=arts,
        )

        config_file = getattr(cfg, "_config_path", None)
        diagnostics = {
            "local_config": "ok",
            "config_source": str(config_file) if config_file else "defaults_or_override",
            "process_loaded": {
                "mode": profile.mode,
                "host": profile.host,
                "user": profile.user,
                "port": profile.port,
                "strict_host_key": profile.strict_host_key,
            },
            "remote_verification": "not_checked",
            "scheduler_acceptance": "not_observed",
        }
        guarantees = _guarantees_for(profile.mode, identity_scope)

        return cls(
            plan_version=PLAN_VERSION,
            cluster=profile.name,
            mode=profile.mode,
            target_key=target_key_for(profile),
            target_summary={
                "name": profile.name,
                "host": profile.host,
                "user": profile.user,
                "port": profile.port,
                "mode": profile.mode,
                "helper_command": profile.helper_command if profile.mode == "helper" else None,
            },
            workdir=resolved_workdir,
            intent_key=intent.intent_key(),
            identity_scope=identity_scope,
            command=effective_command if identity_scope == "command" else None,
            input_manifest=manifest,
            resources=resource_spec.to_dict(),
            resource_fingerprint=resource_spec.fingerprint(),
            expected_artifacts=[{
                "name": a.name,
                "path_pattern": a.path_pattern,
                "description": a.description,
            } for a in arts],
            original_script_sha256=orig_sha,
            script=final_script,
            script_sha256=hashlib.sha256(final_script.encode("utf-8")).hexdigest(),
            guarantees=guarantees,
            diagnostics=diagnostics,
        )

    @classmethod
    def from_intent(
        cls,
        intent: Intent,
        resource_spec: ResourceSpec,
        job_script: str,
        *,
        cluster: Optional[str] = None,
        config: Optional[Config] = None,
    ) -> "SubmissionPlan":
        plan = cls.from_script(
            job_script,
            cluster=cluster,
            workdir=intent.workdir,
            resources=resource_spec,
            command=intent.command,
            input_manifest=intent.input_manifest,
            expected_artifacts=intent.expected_artifacts,
            config=config,
        )
        if plan.intent_key != intent.intent_key():
            raise PlanError("生成的计划 intent_key 与传入 Intent 不一致")
        return plan

    @classmethod
    def from_toml(
        cls,
        spec: str | os.PathLike[str] | Mapping[str, Any],
        *,
        cluster: Optional[str] = None,
        config: Optional[Config] = None,
    ) -> "SubmissionPlan":
        """从 ``spec.toml``（路径、TOML 文本或已解析 dict）编译规范计划。

        兼容 `examples/submit_spec.toml` 的 ``[cluster] / [intent] / [resources]``
        布局，也接受顶层 ``job_script`` + ``attempt_token`` 的旧式规格（兼容层）。
        """
        base_dir: Optional[Path] = None
        if isinstance(spec, Mapping):
            doc = dict(spec)
        else:
            text_or_path = os.fspath(spec)
            candidate = Path(text_or_path)
            if ("\n" not in text_or_path) and candidate.is_file():
                raw = candidate.read_bytes()
                base_dir = candidate.resolve().parent
                try:
                    doc = tomllib.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
                    raise PlanError(f"无法解析 TOML 规格 {candidate}: {exc}", code="invalid_toml") from exc
            else:
                try:
                    doc = tomllib.loads(text_or_path)
                except tomllib.TOMLDecodeError as exc:
                    raise PlanError(f"TOML 语法错误: {exc}", code="invalid_toml") from exc

        cfg = config or get_config()
        cluster_section = doc.get("cluster")
        spec_cluster_name: Optional[str] = None
        remote_workdir_hint: Optional[str] = None
        if isinstance(cluster_section, Mapping):
            raw_name = cluster_section.get("name")
            if raw_name is not None and not isinstance(raw_name, str):
                raise PlanError("cluster.name 必须是字符串", code="cluster_conflict")
            spec_cluster_name = raw_name
            rw = cluster_section.get("remote_workdir")
            if isinstance(rw, str) and rw.strip():
                remote_workdir_hint = rw
        elif isinstance(cluster_section, str):
            spec_cluster_name = cluster_section
        elif cluster_section is not None:
            raise PlanError("cluster 必须是字符串或 [cluster] 表", code="cluster_conflict")

        if cluster is not None and spec_cluster_name is not None and cluster != spec_cluster_name:
            raise PlanError(
                f"--cluster={cluster} 与规格中的 cluster={spec_cluster_name} 冲突",
                code="cluster_conflict",
            )
        chosen_cluster = cluster if cluster is not None else spec_cluster_name

        intent_section = doc.get("intent")
        intent_map: dict[str, Any] = dict(intent_section) if isinstance(intent_section, Mapping) else {}
        resources_section = doc.get("resources")
        if isinstance(resources_section, Mapping):
            resource_spec = _resource_spec_from_mapping(resources_section)
        elif isinstance(doc.get("job_script"), str):
            # 旧式 job_script 规格只给 token 时也允许从脚本提取资源
            resource_spec = None
        else:
            resource_spec = ResourceSpec()

        workdir = (
            intent_map.get("workdir")
            or doc.get("workdir")
            or remote_workdir_hint
        )

        raw_script = doc.get("job_script")
        if raw_script is None and doc.get("script"):
            script_rel = doc["script"]
            if not isinstance(script_rel, str):
                raise PlanError("script 字段必须是相对脚本文件路径")
            script_path = Path(script_rel)
            if not script_path.is_absolute():
                if base_dir is None:
                    raise PlanError("从内存 dict 使用相对 script 路径时必须改用 script 绝对路径或直接给 job_script")
                script_path = base_dir / script_path
            try:
                raw_script = script_path.read_text(encoding="utf-8")
            except OSError as exc:
                raise PlanError(f"读取脚本文件失败 {script_path}: {exc}", code="script_missing") from exc

        command = intent_map.get("command", doc.get("command"))
        manifest = intent_map.get("input_manifest", doc.get("input_manifest"))
        artifacts = intent_map.get("expected_artifacts", doc.get("expected_artifacts"))
        env_setup = doc.get("env_setup")
        if env_setup is not None and not isinstance(env_setup, list):
            raise PlanError("env_setup 必须是字符串列表")

        if raw_script is None:
            if command is None:
                raise PlanError(
                    "规格既没有 job_script/script，也没有 intent.command，无法生成可执行计划",
                    code="missing_script",
                )
            if not workdir:
                raise PlanError("使用 intent.command 编译脚本时必须提供 intent.workdir")
            assert resource_spec is not None
            raw_script = _script_from_command(command, str(workdir), resource_spec, env_setup)

        if not isinstance(raw_script, str):
            raise PlanError("job_script 必须是字符串")

        # 若用户显式声明了 workdir，直接走冲突校验；否则用脚本 --chdir 或 remote_workdir 提示
        effective_workdir = str(workdir) if workdir else None
        return cls.from_script(
            raw_script,
            cluster=chosen_cluster,
            workdir=effective_workdir,
            resources=resource_spec,
            command=str(command) if isinstance(command, str) and command.strip() else None,
            input_manifest=manifest if isinstance(manifest, Mapping) else None,
            expected_artifacts=artifacts,
            config=cfg,
        )


def _resource_spec_from_directives(opts: Mapping[str, str]) -> ResourceSpec:
    kwargs: dict[str, Any] = {}
    if opts.get("cpus-per-task"):
        try:
            kwargs["cpu"] = int(opts["cpus-per-task"])
        except ValueError as exc:
            raise PlanError(f"--cpus-per-task 不是整数: {opts['cpus-per-task']}") from exc
    if opts.get("mem"):
        kwargs["memory_gb"] = _parse_mem_gb(opts["mem"])
    if opts.get("time"):
        kwargs["time_limit_min"] = _parse_time_min(opts["time"])
    if opts.get("partition"):
        kwargs["partition"] = opts["partition"]
    if opts.get("nodelist"):
        kwargs["nodelist"] = opts["nodelist"]
    if opts.get("account"):
        kwargs["account"] = opts["account"]
    if opts.get("qos"):
        kwargs["qos"] = opts["qos"]
    if opts.get("job-name"):
        kwargs["job_name"] = opts["job-name"]
    if opts.get("gres"):
        kwargs["gres"] = opts["gres"]
    return _resource_spec_from_mapping(kwargs) if kwargs else ResourceSpec()


def _parse_mem_gb(text: str) -> float:
    import re

    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([KMGT]?)I?B?", text.strip(), re.IGNORECASE)
    if not match:
        raise PlanError(f"无法解析内存规格 {text!r}（支持如 8G、8192M、64G）")
    value = float(match.group(1))
    unit = match.group(2).upper()
    factor = {"": 1.0, "K": 1 / (1024 * 1024), "M": 1 / 1024, "G": 1.0, "T": 1024.0}[unit]
    return round(value * factor, 4)


def _parse_time_min(text: str) -> int:
    text = text.strip()
    parts = text.split(":")
    try:
        if len(parts) == 3:
            hours, minutes, seconds = (int(p) for p in parts)
            return max(1, hours * 60 + minutes + (1 if seconds else 0))
        if len(parts) == 2 and parts[0].isdigit():
            days, rest = int(parts[0]), parts[1].split(":")
            if len(rest) == 2:
                return max(1, (days * 24 + int(rest[0])) * 60 + int(rest[1]))
        if text.isdigit():
            return max(1, int(text))
    except ValueError:
        pass
    raise PlanError(f"无法解析时限 {text!r}（支持 MM 或 HH:MM:SS）")


def _guarantees_for(mode: str, identity_scope: str) -> Dict[str, str]:
    scope_label = "逻辑 Intent（command + workdir + input_manifest）" if identity_scope == "command" else "最终提交脚本字节 SHA-256 + workdir"
    if mode == "helper":
        cross = "同一远端 helper 账本下跨客户端按 token 去重；客户端本机账本提供意图级复用与对账"
    elif mode == "local":
        cross = "本机 SQLite 账本在单机/同库客户端间提供意图级原子认领"
    else:
        cross = "本机 SQLite 账本在本机客户端与重启间提供原子认领；跨机器不共享本地账本"
    return {
        "idempotency_scope": scope_label,
        "ledger_authority": "local_sqlite" if mode in ("ssh", "local") else "local_sqlite+remote_helper",
        "cross_client_guarantee": cross,
        "remote_acceptance": "sbatch 返回 job_id 前先行在本地 SQLite 持久化 attempt token",
    }

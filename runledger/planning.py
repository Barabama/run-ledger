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
import re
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
    alias_map = {"cpus_per_task": "cpu", "mem": "memory_gb", "time": "time_limit_min", "job-name": "job_name"}
    clean: dict[str, Any] = {}
    for raw_key, value in data.items():
        key = alias_map.get(str(raw_key), str(raw_key))
        if isinstance(value, dict):
            raise PlanError(f"资源字段 {key} 不能是嵌套表")
        if isinstance(value, str) and key == "time_limit_min":
            value = _parse_time_min(value)
        elif isinstance(value, str) and key == "memory_gb":
            value = _parse_mem_gb(value)
        elif key == "memory_gb" and isinstance(value, (int, float)) and not isinstance(value, bool):
            value = float(value)
        clean[key] = value
    try:
        return ResourceSpec(**clean)
    except (TypeError, ValueError) as exc:
        raise PlanError(f"资源配置无效: {exc}") from exc


def _merge_resources_into_script(
    job_script: str,
    resources: ResourceSpec | Mapping[str, Any],
) -> tuple[str, ResourceSpec]:
    """把调用方显式给定的资源字段合并进最终脚本，保证计划记录的资源与实际提交字节一致。

    规则（对所有集群一致，不为特定集群开专用口子）：
    - ``Mapping`` 输入只合并其中**显式给出**的字段（避免默认 ``cpu=1`` 覆盖脚本原有的 ``--cpus-per-task``）；
      合并后用脚本所有 directives 解析出最终 ``ResourceSpec`` 元数据。
    - ``ResourceSpec`` 输入把其核心资源字段与已设置的可选字段合并。
    - 若脚本已声明同名指令且值不一致，明确报 ``PlanError``（不静默改写用户脚本或忽略参数）。
    """
    field_to_opts: dict[str, tuple[str, ...]] = {
        "cpu": ("cpus-per-task", "c"),
        "memory_gb": ("mem", "m"),
        "time_limit_min": ("time", "t"),
        "partition": ("partition", "p"),
        "nodelist": ("nodelist", "w"),
        "account": ("account", "A"),
        "qos": ("qos", "q"),
        "job_name": ("job-name", "J"),
        "gres": ("gres",),
        "gpu_count": ("gres",),
        "gpu_type": ("gres",),
    }
    key_aliases = {"cpus_per_task": "cpu", "mem": "memory_gb", "time": "time_limit_min", "job-name": "job_name"}

    if isinstance(resources, ResourceSpec):
        # ResourceSpec 的核心字段默认值代表“未显式指定”（cpu=1, memory_gb=2.0, time_limit_min=60, partition=""）。
        # 若脚本已声明该选项，以脚本声明为准（避免默认 partition=partCPU 误伤无默认分区的集群）；
        # 若脚本未声明该选项，则把 ResourceSpec 的值补齐进脚本。
        given: dict[str, Any] = {
            "cpu": resources.cpu if resources.cpu != 1 else None,
            "memory_gb": resources.memory_gb if resources.memory_gb != 2.0 else None,
            "time_limit_min": resources.time_limit_min if resources.time_limit_min != 60 else None,
            "partition": resources.partition if resources.partition else None,
        }
        for k in ("nodelist", "account", "qos", "job_name", "gres", "gpu_type"):
            if getattr(resources, k, None) is not None:
                given[k] = getattr(resources, k)
        if resources.gpu_count:
            given["gpu_count"] = resources.gpu_count
        given.update(resources.extra_kwargs)
    else:
        raw_map = {key_aliases.get(str(k), str(k)): v for k, v in resources.items()}
        # 统一规范化字符串单位（如 "30m"、"02:00"、"8G"、"512M"），只合并显式给出的键
        normalized = _resource_spec_from_mapping(raw_map)
        given = {}
        for k in raw_map:
            canon = key_aliases.get(str(k), str(k))
            given[canon] = getattr(normalized, canon) if hasattr(normalized, canon) and canon in (
                "cpu", "memory_gb", "time_limit_min", "partition", "nodelist", "account", "qos", "job_name", "gres", "gpu_type", "gpu_count",
            ) else raw_map[k]

    original_script = job_script
    directives, body = split_script(job_script)
    opts = parse_sbatch_directives(directives)

    for field, value in given.items():
        if value is None:
            continue
        if field == "gpu_count" or field == "gpu_type":
            # 由 gpu_count/gpu_type/gres 统一在下面处理
            continue
        if field == "gres":
            # gres 与 gpu_count/gpu_type 统一在下方 GPU 块处理，避免重复生成 --gres
            continue
        if field not in field_to_opts and field not in opts:
            # 额外 sbatch 长选项（如 constraint）
            long_name = field.replace("_", "-")
            if long_name in opts and value is not True:
                if str(opts[long_name]) != str(value):
                    raise PlanError(f"资源 {long_name}={value} 与脚本声明 --{long_name}={opts[long_name]} 冲突")
            if long_name not in opts and value is not False and value is not None:
                directives.append(f"#SBATCH --{long_name}" if value is True else f"#SBATCH --{long_name}={value}")
            continue

        names = field_to_opts.get(field, (field,))
        primary = names[0]
        existing_val = None
        for n in names:
            if n in opts:
                existing_val = opts[n]
                break

        if field == "memory_gb":
            new_repr = f"{int(round(float(value) * 1024))}M" if float(value) != int(float(value)) or float(value) < 1 else f"{int(float(value))}G"
            if existing_val is not None and abs(_parse_mem_gb(str(existing_val)) - float(value)) > 1e-6:
                raise PlanError(f"resources.{field}={value} 与脚本 --mem={existing_val} 冲突")
        elif field == "time_limit_min":
            new_repr = str(int(value))
            if existing_val is not None and _parse_time_min(str(existing_val)) != int(value):
                raise PlanError(f"resources.{field}={value} 与脚本 --time={existing_val} 冲突")
        else:
            new_repr = str(value)
            if existing_val is not None and str(existing_val) != new_repr:
                raise PlanError(f"resources.{field}={value} 与脚本 --{primary}={existing_val} 冲突")

        if existing_val is None and new_repr != "" and value is not None:
            directives.append(f"#SBATCH --{primary}={new_repr}")

    # GPU 资源合并：显式 gres 优先于 gpu_count（与 ResourceSpec 语义一致），绝不重复生成 --gres
    if given.get("gres") is not None:
        want_gres = str(given["gres"])
        if "gres" in opts and str(opts["gres"]) != want_gres:
            raise PlanError(f"resources.gres={want_gres} 与脚本 --gres={opts['gres']} 冲突")
        if "gres" not in opts and want_gres:
            directives.append(f"#SBATCH --gres={want_gres}")
    elif given.get("gpu_count"):
        label = f"gpu:{given['gpu_type']}" if given.get("gpu_type") else "gpu"
        want_gres = f"{label}:{int(given['gpu_count'])}"
        if "gres" in opts and str(opts["gres"]) != want_gres:
            raise PlanError(f"resources gres={want_gres} 与脚本 --gres={opts['gres']} 冲突")
        if "gres" not in opts:
            directives.append(f"#SBATCH --gres={want_gres}")

    # 若 directives 未变化，直接返回原始脚本字节，确保零差异
    orig_dir, orig_body = split_script(original_script)
    if directives == orig_dir:
        text = original_script
    else:
        text = "#!/bin/bash\n" + "\n".join(directives) + "\n" + "\n".join(body) + "\n"
    return text, _parse_resources_from_script(text)


def _parse_resources_from_script(text: str) -> ResourceSpec:
    check_opts, _ = split_script(text)
    final_opts = parse_sbatch_directives(check_opts)
    # 最终元数据永远由实际提交的脚本指令解析得出，保证 plan.resources 与脚本严格一致
    final_spec = _resource_spec_from_directives(final_opts)
    known_long_opts = {
        "cpus-per-task", "mem", "time", "partition", "nodelist",
        "account", "qos", "job-name", "gres", "chdir",
    }
    known_short_opts = {"c", "m", "t", "p", "w", "A", "q", "J"}
    extra_directives: dict[str, Any] = {}
    for opt_key, opt_val in final_opts.items():
        if opt_key in known_long_opts or opt_key in known_short_opts:
            continue
        norm_key = opt_key.replace("-", "_")
        val: Any = True if opt_val == "" else opt_val
        extra_directives[norm_key] = val
    if extra_directives:
        combined_kwargs = dict(final_spec.extra_kwargs)
        combined_kwargs.update(extra_directives)
        final_spec = ResourceSpec(
            cpu=final_spec.cpu,
            memory_gb=final_spec.memory_gb,
            gpu_count=final_spec.gpu_count,
            time_limit_min=final_spec.time_limit_min,
            partition=final_spec.partition,
            nodelist=final_spec.nodelist,
            account=final_spec.account,
            qos=final_spec.qos,
            job_name=final_spec.job_name,
            gres=final_spec.gres,
            gpu_type=final_spec.gpu_type,
            **combined_kwargs,
        )
    return final_spec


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

        job_script, resource_spec = _merge_resources_into_script(job_script, resources or {})

        # profile 级通用默认（default_partition / account）：仅当脚本与显式 resources 均未指定时补齐
        directives, _ = split_script(job_script)
        opts = parse_sbatch_directives(directives)
        profile_defaults: dict[str, str] = {}
        has_partition = "partition" in opts or "p" in opts
        has_account = "account" in opts or "A" in opts
        if not has_partition and getattr(profile, "default_partition", None):
            profile_defaults["partition"] = profile.default_partition
        if not has_account and getattr(profile, "account", None):
            profile_defaults["account"] = profile.account
        if profile_defaults:
            job_script, _ = _merge_resources_into_script(job_script, profile_defaults)
        directives, _ = split_script(job_script)
        opts = parse_sbatch_directives(directives)
        resource_spec = _parse_resources_from_script(job_script)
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
            # 未给 [resources] 时从脚本自身指令提取资源，避免默认 partCPU 与脚本分区冲突
            resource_spec = None
        elif isinstance(doc.get("script"), str):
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
    opts = dict(opts)
    for short, long_name in (
        ("c", "cpus-per-task"), ("m", "mem"), ("t", "time"), ("p", "partition"),
        ("w", "nodelist"), ("A", "account"), ("q", "qos"), ("J", "job-name"),
    ):
        if long_name not in opts and short in opts:
            opts[long_name] = opts[short]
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
    # Slurm 规范：--mem 不带单位后缀时单位为 MB（与 to_sbatch_flags 输出 --mem={GiB*1024} 一致）
    factor = {"": 1 / 1024, "K": 1 / (1024 * 1024), "M": 1 / 1024, "G": 1.0, "T": 1024.0}[unit]
    return round(value * factor, 4)


def _parse_time_min(text: str) -> int:
    raw = str(text).strip()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([mMhHdD])", raw)
    if m:
        factor = {"m": 1, "h": 60, "d": 1440}[m.group(2).lower()]
        return max(1, int(round(float(m.group(1)) * factor)))
    try:
        # Slurm 标准格式：MM、HH:MM、HH:MM:SS、D-HH:MM:SS（另兼容 D:HH:MM）
        if "-" in raw:
            day_part, rest = raw.split("-", 1)
            days = int(day_part)
            sub = [int(x) for x in rest.split(":")]
            if days >= 0 and len(sub) in (2, 3):
                total_min = days * 1440 + sub[0] * 60 + sub[1] + ((1 if sub[2] else 0) if len(sub) == 3 else 0)
                if total_min > 0 and all(x >= 0 for x in sub):
                    return total_min
            raise ValueError
        parts = [int(p) for p in raw.split(":")]
        if any(p < 0 for p in parts):
            raise ValueError
        if len(parts) == 1:
            return max(1, parts[0])
        if len(parts) == 2:
            # HH:MM
            return max(1, parts[0] * 60 + parts[1])
        if len(parts) == 3:
            # HH:MM:SS
            return max(1, parts[0] * 60 + parts[1] + (1 if parts[2] else 0))
    except ValueError:
        pass
    raise PlanError(f"无法解析时限 {text!r}（支持分钟数如 30/30m，或 HH:MM、HH:MM:SS、D-HH:MM:SS）")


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

"""模型层公开契约：Intent / ResourceSpec / Attempt / Artifact 的校验与身份行为。

intent_key v2 的排除项用公开行为验证：资源与时间限制通过 ``submit()`` 走
``ResourceSpec``，不能通过公共 API 设置的 run_id/attempt/timestamp/job_id/labels
不做虚构断言（见 docs/planning/test-consolidation-notes.md）。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath

import pytest

from runledger import (
    Artifact,
    ArtifactValidationState,
    Attempt,
    AttemptState,
    Intent,
    ResourceSpec,
)
from runledger.ledger import SlurmJobManagerLedger
from runledger.models import JobRecord, ReconciliationResult, SubmissionResult


def _rich_intent() -> Intent:
    return Intent(
        command="bash run.sh",
        workdir="/data/proj",
        input_manifest={"a.dat": "h1", "b.dat": "h2"},
        expected_artifacts=[Artifact("log", "*.log", "stdout log")],
    )


def test_intent_and_resource_spec_public_contract():
    """构造与渲染：Intent 规范化工作目录，ResourceSpec 生成 sbatch 参数。"""
    intent = Intent(
        command="python train.py --epochs 2",
        workdir="/home/user/proj",
        input_manifest={"data/train.csv": "sha256:abc"},
        expected_artifacts=[Artifact("model", "outputs/*.pt")],
    )
    spec = ResourceSpec(cpu=4, memory_gb=8, time_limit_min=120, partition="partGPU")

    assert intent.command == "python train.py --epochs 2"
    assert intent.workdir == str(PurePosixPath("/home/user/proj"))
    assert spec.to_sbatch_flags()[:2] == ["--cpus-per-task=4", "--mem=8192"]
    assert len(intent.intent_key()) == 16


@pytest.mark.parametrize(
    "kwargs, needle",
    [
        ({"command": "", "workdir": "/tmp"}, "command"),
        ({"command": "   ", "workdir": "/tmp"}, "command"),
        ({"command": "echo", "workdir": ""}, "workdir"),
        ({"command": "echo", "workdir": "relative/dir"}, "绝对路径"),
        ({"command": "echo", "workdir": "/tmp", "input_manifest": ["bad"]}, "映射"),
        (
            {"command": "echo", "workdir": "/tmp", "expected_artifacts": [object()]},
            "Artifact",
        ),
    ],
)
def test_intent_validation_rejects_invalid_inputs(kwargs, needle):
    """公开构造校验：非法字段快速失败并说明原因。"""
    with pytest.raises(ValueError) as excinfo:
        Intent(**kwargs)
    assert needle in str(excinfo.value)


def test_intent_key_is_stable():
    """结构相同的 Intent 产生相同 key，同一对象的 key 跨调用稳定。"""
    assert _rich_intent().intent_key() == _rich_intent().intent_key()
    intent = _rich_intent()
    assert intent.intent_key() == intent.intent_key()


def test_intent_manifest_order_does_not_matter():
    """input_manifest 的插入顺序不影响 key（排序后哈希）。"""
    a = Intent("echo", "/tmp", {"x": "1", "y": "2"})
    b = Intent("echo", "/tmp", {"y": "2", "x": "1"})
    assert a.intent_key() == b.intent_key()


@pytest.mark.parametrize(
    "change",
    [
        pytest.param({"command": "bash other.sh"}, id="command"),
        pytest.param({"workdir": "/data/other"}, id="workdir"),
        pytest.param({"input_manifest": {"a.dat": "h1"}}, id="input_manifest"),
    ],
)
def test_intent_key_v2_single_field_changes(change):
    """v2：每次只改 command / workdir / input_manifest 之一，key 必须改变。"""
    base = _rich_intent()
    fields = {
        "command": base.command,
        "workdir": base.workdir,
        "input_manifest": base.input_manifest,
    }
    fields.update(change)
    changed = Intent(**fields)
    assert changed.intent_key() != base.intent_key()


def test_expected_artifacts_do_not_change_key():
    """验收口径（expected_artifacts，含 description）不参与 intent_key。"""
    one = Intent("echo", "/tmp", expected_artifacts=[Artifact("out", "*.txt", "first")])
    two = Intent("echo", "/tmp", expected_artifacts=[Artifact("out", "*.txt", "second")])
    other = Intent("echo", "/tmp", expected_artifacts=[Artifact("log", "*.log")])
    none = Intent("echo", "/tmp")
    assert one.intent_key() == two.intent_key() == other.intent_key() == none.intent_key()


def test_intent_key_v2_resources_do_not_change_key(temp_db):
    """资源/时间限制变化不改变 intent_key：两种 ResourceSpec 复用同一 attempt，指纹不同。"""
    intent = _rich_intent()
    from runledger.backends.fake_slurm import FakeSlurmBackend

    ledger = SlurmJobManagerLedger(temp_db, FakeSlurmBackend(latency_sec=0.0))
    first = ledger.submit(intent, ResourceSpec(cpu=1, time_limit_min=30), "job.sh")
    second = ledger.submit(intent, ResourceSpec(cpu=8, time_limit_min=240), "job.sh")

    assert first.attempt_id == second.attempt_id
    assert ledger.reconciliation_lookup(str(first.attempt_token)) is not None
    assert ResourceSpec(cpu=1, time_limit_min=30).fingerprint() != ResourceSpec(
        cpu=8, time_limit_min=240
    ).fingerprint()
    assert ResourceSpec(cpu=1).fingerprint() != ResourceSpec(cpu=8).fingerprint()


def test_intent_validate_rejects_bad_entries():
    """validate() 捕获空 manifest 路径/哈希与重复产物名。"""
    with pytest.raises(ValueError, match="路径"):
        Intent("echo", "/tmp", {"": "h"}).validate()
    with pytest.raises(ValueError, match="hash"):
        Intent("echo", "/tmp", {"a": ""}).validate()

    duplicate = Intent(
        "echo",
        "/tmp",
        expected_artifacts=[Artifact("same", "a/*"), Artifact("same", "b/*")],
    )
    with pytest.raises(ValueError, match="重复"):
        duplicate.validate()


def test_attempt_validation_contract():
    """Attempt.validate()：合法生命周期通过；非法状态给出明确原因。"""
    now = datetime.now(timezone.utc)
    Attempt(
        intent_key="deadbeefdeadbeef",
        state=AttemptState.SUCCEEDED,
        created_at=now,
        submitted_at=now + timedelta(seconds=1),
        started_at=now + timedelta(seconds=2),
        exited_at=now + timedelta(seconds=3),
        exit_code=0,
    ).validate()

    with pytest.raises(ValueError, match="reason"):
        Attempt(intent_key="k" * 16, state=AttemptState.REJECTED).validate()
    with pytest.raises(ValueError, match="exit_code"):
        Attempt(intent_key="k" * 16, state=AttemptState.SUCCEEDED, exit_code=137).validate()
    with pytest.raises(ValueError, match="时间戳顺序"):
        Attempt(
            intent_key="k" * 16,
            state=AttemptState.RUNNING,
            created_at=now,
            submitted_at=now - timedelta(minutes=5),
        ).validate()


def test_db_style_string_fields_coerce():
    """SQLite/JSON 中的字符串 UUID 与状态名被规范化为强类型。"""
    attempt_id = uuid.uuid4()
    token = uuid.uuid4()
    attempt = Attempt(
        attempt_id=str(attempt_id),
        attempt_token=str(token),
        intent_key="k" * 16,
        state="running",
    )
    assert attempt.attempt_id == attempt_id
    assert attempt.attempt_token == token
    assert attempt.state is AttemptState.RUNNING
    with pytest.raises(TypeError):
        Attempt(intent_key="k" * 16, state=42)

    result = SubmissionResult(
        success=False,
        attempt_id=str(uuid.uuid4()),
        state="SUBMISSION_UNKNOWN",
        attempt_token=str(token),
    )
    assert result.state is AttemptState.SUBMISSION_UNKNOWN
    assert result.attempt_token == token

    reconciled = ReconciliationResult(
        matched=1, job_id="42", new_state="queued", job_ids=None
    )
    assert reconciled.new_state is AttemptState.QUEUED
    assert reconciled.job_ids == []


def test_resource_spec_sbatch_flags():
    """ResourceSpec 的 sbatch 参数渲染覆盖 named flags / GRES / extras。"""
    spec = ResourceSpec(
        cpu=2,
        memory_gb=4,
        gpu_count=1,
        gpu_type="v100",
        time_limit_min=30,
        nodelist="node01",
        constraint="gpu40",
    )
    flags = spec.to_sbatch_flags()
    assert "--cpus-per-task=2" in flags
    assert "--mem=4096" in flags
    assert "--time=30" in flags
    assert "--gres=gpu:v100:1" in flags
    assert "--nodelist=node01" in flags
    assert "--constraint=gpu40" in flags

    # 未指定型号时按 Slurm 通用 GPU 类型渲染，不绑定特定集群的 v100
    generic = ResourceSpec(gpu_count=2)
    assert "--gres=gpu:2" in generic.to_sbatch_flags()
    assert "gpu_type" not in generic.to_sbatch_flags()
    assert "--gpu-type" not in " ".join(generic.to_sbatch_flags())


def test_resource_spec_toml_contract():
    """TOML 往返保留指纹；嵌套表是配置错误。"""
    spec = ResourceSpec(cpu=3, memory_gb=1.5, job_name="demo")
    restored = ResourceSpec.from_toml(spec.to_toml())
    assert restored == spec
    assert restored.fingerprint() == spec.fingerprint()
    with pytest.raises(ValueError, match="嵌套表"):
        ResourceSpec.from_toml("[resource_spec]\ncpu = { nested = 1 }")


def test_artifact_defaults_to_unchecked():
    """Artifact 初始为 UNCHECKED 且无错误；身份字段不可为空。"""
    art = Artifact("out", "results/*.csv")
    assert art.validation_state is ArtifactValidationState.UNCHECKED
    assert art.validation_error is None
    with pytest.raises(ValueError):
        Artifact("", "results/*.csv")


def test_job_record_normalises_null_timestamps():
    """Slurm 的 'N/A' 时间戳变为 None；空 job_id 被拒绝。"""
    record = JobRecord(job_id="7", slurm_state="PENDING", submit_time="N/A")
    assert record.submit_time is None
    with pytest.raises(ValueError):
        JobRecord(job_id="", slurm_state="PENDING")

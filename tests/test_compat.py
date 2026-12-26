"""SlurmConfig 兼容层：与 ResourceSpec 的单位换算和往返转换。"""

import pytest

from runledger import AttemptState, ResourceSpec, SlurmConfig


@pytest.mark.parametrize("state", list(AttemptState))
def test_submit_command_replays_existing_intent(ledger, make_intent, state):
    intent = make_intent()
    key = ledger.register_intent(intent)
    first, created = ledger.create_attempt_if_none_active(key, "initial")
    assert created
    ledger.update_attempt_state(str(first.attempt_id), state, job_id="123")
    job_id = ledger.submit_command(intent.command, {"cpu": 4}, workdir=intent.workdir)
    history = ledger.get_attempt_history(intent.intent_key())
    retry = state in (AttemptState.REJECTED, AttemptState.NOT_SUBMITTED)
    assert ledger.backend.sbatch_calls == int(retry)
    assert len(history) == 1 + int(retry)
    assert history[0].attempt_id == first.attempt_id and history[0].state == state
    if retry:
        assert job_id and job_id == history[1].job_id
        assert history[1].attempt_token != first.attempt_token
    elif state in (AttemptState.QUEUED, AttemptState.RUNNING, AttemptState.SUCCEEDED):
        assert job_id == "123"
    else:
        assert job_id is None


def test_slurm_config_roundtrip():
    """旧版 MB 配置与 ResourceSpec 的双向转换保持字段与指纹。"""
    spec = ResourceSpec(
        cpu=4, memory_gb=16, gpu_count=2, time_limit_min=120, partition="partGPU"
    )
    with pytest.warns(DeprecationWarning, match="0.2.x"):
        config = SlurmConfig.from_resource_spec(spec)
    with pytest.warns(DeprecationWarning, match="0.2.x"):
        expected = SlurmConfig(cpu=4, memory=16 * 1024, gpu=2, time=120, partition="partGPU", nodelist=None)
    assert config == expected
    restored = config.to_resource_spec()
    assert restored.cpu == spec.cpu
    assert restored.memory_gb == spec.memory_gb
    assert restored.gpu_count == spec.gpu_count
    assert restored.time_limit_min == spec.time_limit_min
    assert restored.partition == spec.partition
    assert restored.fingerprint() == spec.fingerprint()

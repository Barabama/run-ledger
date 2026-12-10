"""SlurmConfig 兼容层：与 ResourceSpec 的单位换算和往返转换。"""

from runledger import ResourceSpec, SlurmConfig


def test_slurm_config_roundtrip():
    """旧版 MB 配置与 ResourceSpec 的双向转换保持字段与指纹。"""
    spec = ResourceSpec(
        cpu=4, memory_gb=16, gpu_count=2, time_limit_min=120, partition="partGPU"
    )
    config = SlurmConfig.from_resource_spec(spec)
    assert config == SlurmConfig(
        cpu=4, memory=16 * 1024, gpu=2, time=120, partition="partGPU", nodelist=None
    )
    restored = config.to_resource_spec()
    assert restored.cpu == spec.cpu
    assert restored.memory_gb == spec.memory_gb
    assert restored.gpu_count == spec.gpu_count
    assert restored.time_limit_min == spec.time_limit_min
    assert restored.partition == spec.partition
    assert restored.fingerprint() == spec.fingerprint()

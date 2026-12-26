#!/usr/bin/env python3
"""示例：v2 intent_key 契约，以及 Intent / ResourceSpec / SubmissionPlan 的关系。

intent_key 只由 command、规范化后的 workdir（POSIX 语义）和 input_manifest 决定；
resources（对应 resource_fingerprint）和 expected_artifacts 都不参与 intent_key。

    python -B examples/fingerprint.py
"""

import sys
from pathlib import Path

if __package__ in (None, "") and str(Path(__file__).resolve().parent.parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from runledger import Artifact, Intent, ResourceSpec, SubmissionPlan
from runledger.config import ClusterConfig, Config

# 纯本地编译计划所需的占位集群配置：不会发起任何网络或 SSH 连接。
LOCAL_CFG = Config(
    clusters={"demo-cluster": ClusterConfig(name="demo-cluster", host="example.invalid")},
    default_cluster="demo-cluster",
)
WORK_DIR = "/nfs_hdd/2025/example/job1"


def build(workdir: str = WORK_DIR, artifacts: list[Artifact] | None = None) -> Intent:
    return Intent(
        command="python train.py --config cfg.yaml",
        workdir=workdir,
        input_manifest={"cfg.yaml": "sha256:abc123", "data.npz": "sha256:def456"},
        expected_artifacts=artifacts if artifacts is not None else [
            Artifact(name="model", path_pattern="out/model.pt")
        ],
    )


def main() -> None:
    a = build()
    same_but_dotted = build("/nfs_hdd/2025/example/./job1/")
    diff_manifest_order = Intent(
        command=a.command,
        workdir=a.workdir,
        input_manifest={"data.npz": "sha256:def456", "cfg.yaml": "sha256:abc123"},
    )
    diff_workdir = build("/nfs_hdd/2025/example/job2")
    diff_command = Intent(
        command="python train.py --epochs 20", workdir=a.workdir, input_manifest=a.input_manifest
    )
    diff_manifest = Intent(
        command=a.command,
        workdir=a.workdir,
        input_manifest={"cfg.yaml": "sha256:CHANGED"},
    )
    diff_artifacts = build(artifacts=[Artifact(name="ckpt", path_pattern="out/*.ckpt")])

    print("workdir POSIX 规范化后相同:", a.intent_key() == same_but_dotted.intent_key())
    print("input_manifest 键顺序无关:  ", a.intent_key() == diff_manifest_order.intent_key())
    print("expected_artifacts 不参与:  ", a.intent_key() == diff_artifacts.intent_key())
    print("改 workdir 改 intent_key:    ", a.intent_key() != diff_workdir.intent_key())
    print("改 command 改 intent_key:    ", a.intent_key() != diff_command.intent_key())
    print("改 input_manifest 改 key:    ", a.intent_key() != diff_manifest.intent_key())

    cpu_spec = ResourceSpec(cpu=4, memory_gb=16, time_limit_min=120, partition="partCPU", job_name="train-cpu")
    gpu_spec = ResourceSpec(
        cpu=8, memory_gb=32, time_limit_min=240, partition="partGPU",
        gpu_count=1, gpu_type="v100", job_name="train-gpu",
    )
    script_cpu = "#!/bin/bash\ncd /nfs_hdd/2025/example/job1\npython train.py --config cfg.yaml\n"
    script_gpu = "#!/bin/bash\n#SBATCH --partition=partGPU\ncd /nfs_hdd/2025/example/job1\npython train.py --config cfg.yaml\n"

    # 同一 Intent 搭配不同 ResourceSpec：intent_key 相同，resource_fingerprint 不同。
    plan_cpu = SubmissionPlan.from_intent(a, cpu_spec, script_cpu, config=LOCAL_CFG)
    plan_gpu = SubmissionPlan.from_intent(a, gpu_spec, script_gpu, config=LOCAL_CFG)

    print(f"\nplan_cpu: intent_key={plan_cpu.intent_key} resource_fingerprint={plan_cpu.resource_fingerprint[:16]}...")
    print(f"plan_gpu: intent_key={plan_gpu.intent_key} resource_fingerprint={plan_gpu.resource_fingerprint[:16]}...")
    assert a.intent_key() == same_but_dotted.intent_key() == diff_artifacts.intent_key()
    assert a.intent_key() not in {diff_workdir.intent_key(), diff_command.intent_key(), diff_manifest.intent_key()}
    assert plan_cpu.intent_key == a.intent_key() == plan_gpu.intent_key
    assert plan_cpu.resource_fingerprint == cpu_spec.fingerprint()
    assert plan_cpu.resource_fingerprint != plan_gpu.resource_fingerprint
    print("结论验证通过：同 intent_key 可对应不同 resource_fingerprint 的提交计划。")


if __name__ == "__main__":
    main()

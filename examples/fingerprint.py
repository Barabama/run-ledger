#!/usr/bin/env python3
"""
示例：intent_key 只由「逻辑计算内容」决定，资源与时间戳不参与。

    python examples/fingerprint.py
"""

from runledger import Artifact, Intent


def build(workdir: str = "/nfs_hdd/2025/example/job1") -> Intent:
    return Intent(
        command="python train.py --config cfg.yaml",
        workdir=workdir,
        input_manifest={"cfg.yaml": "sha256:abc123", "data.npz": "sha256:def456"},
        expected_artifacts=[Artifact(name="model", path_pattern="out/model.pt")],
    )


if __name__ == "__main__":
    a = build()
    b = build()
    c = build("/nfs_hdd/2025/example/job2")

    print("same inputs  ->", a.intent_key(), b.intent_key(), a.intent_key() == b.intent_key())
    print("diff workdir ->", c.intent_key(), a.intent_key() == c.intent_key())

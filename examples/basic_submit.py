#!/usr/bin/env python3
"""
最小示例：用 FakeSlurmBackend 走一遍「意图 → 提交 → 对账」。

无需真实 Slurm 集群，可直接在 Windows 上运行：

    python examples/basic_submit.py
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from runledger import Artifact, Intent, ResourceSpec
from runledger.backends.fake_slurm import FakeSlurmBackend
from runledger.ledger import SlurmJobManagerLedger


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "ledger.db")
        backend = FakeSlurmBackend(latency_sec=0.0)
        ledger = SlurmJobManagerLedger(db_path, backend)

        intent = Intent(
            command="pw.x < pwscf.in > pwscf.out 2>&1",
            workdir="/nfs_hdd/2025/example/job123",
            input_manifest={"pwscf.in": "sha256:placeholder"},
            expected_artifacts=[
                Artifact(name="pwscf_out", path_pattern="pwscf.out"),
            ],
        )
        resources = ResourceSpec(
            cpu=4,
            memory_gb=16,
            time_limit_min=120,
            partition="partCPU",
            job_name="demo-qe",
        )

        print(f"intent_key          = {intent.intent_key()}")
        print(f"resource_fingerprint= {resources.fingerprint()}")

        script_path = str(Path(tmp) / "job.sh")
        Path(script_path).write_text("#!/bin/bash\necho hello\n", encoding="utf-8")

        result = ledger.submit(intent, resources, script_path)
        print(f"submit              = state={result.state.value} job_id={result.job_id}")

        recon = ledger.reconcile(intent.intent_key())
        print(f"reconcile           = matched={recon.matched} job_id={recon.job_id} "
              f"new_state={recon.new_state}")


if __name__ == "__main__":
    main()

"""Opt-in shadow predictions for Spock ephys jobs.

Prediction failures never prevent submission. This prototype does not change requests
or record accounting data; see slurmise-ephys.md for the offline training workflow.
"""

import json
import os
from pathlib import Path


def shadow_prediction(job_id, raw_path, root, config_path=None):
    """Log an estimate using the total AP binary size, without changing the job."""
    config_path = config_path or os.environ.get("U19_SLURMISE_TOML")
    if not config_path:
        return
    try:
        directory = Path(root) / "electrophysiology" / raw_path
        files = list(directory.glob("*.ap.bin"))
        if not files:
            raise ValueError(f"no AP binary files found in {directory}")
        size_gib = sum(path.stat().st_size for path in files) / 1024**3
        from slurmise.api import Slurmise
        from slurmise.job_data import JobData

        estimate, warnings = Slurmise(config_path).raw_predict(
            JobData(job_name="ephys", numerics={"size_gib": size_gib})
        )
        print(
            "slurmise_ephys "
            + json.dumps(
                {
                    "job_id": int(job_id),
                    "size_gib": size_gib,
                    "memory_mb": estimate.memory,
                    "runtime_minutes": estimate.runtime,
                    "warnings": warnings,
                }
            )
        )
    except Exception as exc:
        print(f"slurmise_ephys job_id={job_id} prediction unavailable: {exc}")

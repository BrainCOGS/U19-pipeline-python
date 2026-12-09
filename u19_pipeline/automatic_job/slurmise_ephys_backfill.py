"""Import reviewed historical ephys jobs from Slurm accounting into Slurmise."""

import argparse
import csv
import math
import re
import subprocess
from pathlib import Path


def memory_mib(value):
    """Convert sacct's binary K/M/G/T suffixes to Slurmise MB (MiB)."""
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([KMGT])", value.strip(), re.IGNORECASE)
    if not match:
        raise ValueError(f"invalid MaxRSS: {value!r}")
    amount = (
        float(match.group(1))
        * {"K": 1 / 1024, "M": 1, "G": 1024, "T": 1024**2}[match.group(2).upper()]
    )
    if not math.isfinite(amount) or amount <= 0:
        raise ValueError(f"invalid MaxRSS: {value!r}")
    return amount


def accounting(job_id, output):
    """Use successful parent elapsed time and batch-step peak RSS for one job."""
    rows = list(csv.DictReader(output.splitlines(), delimiter="|"))
    parent = next((row for row in rows if row["JobIDRaw"] == job_id), None)
    batch = next((row for row in rows if row["JobIDRaw"] == f"{job_id}.batch"), None)
    if (
        not parent
        or not batch
        or parent["State"] != "COMPLETED"
        or parent["ExitCode"] != "0:0"
    ):
        raise ValueError("missing parent/batch accounting or job was not successful")
    if batch["State"] != "COMPLETED" or batch["ExitCode"] != "0:0":
        raise ValueError("batch step was not successful")
    elapsed = int(parent["ElapsedRaw"])
    if elapsed <= 0:
        raise ValueError("missing or zero elapsed time")
    return memory_mib(batch["MaxRSS"]), elapsed / 60


def read_accounting(job_id):
    return subprocess.run(
        [
            "sacct",
            "-j",
            job_id,
            "--parsable2",
            "--format=JobIDRaw,State,ExitCode,ElapsedRaw,MaxRSS",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    ).stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--toml", required=True)
    parser.add_argument(
        "--csv", required=True, help="reviewed CSV with slurm_id,size_gib"
    )
    parser.add_argument(
        "--write", action="store_true", help="write records; default is a dry run"
    )
    args = parser.parse_args()
    if args.write:
        from slurmise.api import Slurmise
        from slurmise.job_data import JobData
        from slurmise.job_database import JobDatabase

        slurmise = Slurmise(args.toml)
    failed = False
    with Path(args.csv).open(newline="") as stream:
        for row in csv.DictReader(stream):
            job_id = row.get("slurm_id", "").strip()
            try:
                if not re.fullmatch(r"[0-9]+", job_id):
                    raise ValueError("slurm_id must be a numeric Spock job ID")
                size = float(row["size_gib"])
                if not math.isfinite(size) or size <= 0:
                    raise ValueError("size_gib must be positive and finite")
                memory, minutes = accounting(job_id, read_accounting(job_id))
                if args.write:
                    job = JobData(
                        job_name="ephys",
                        slurm_id=job_id,
                        numerics={"size_gib": size},
                        memory=memory,
                        runtime=minutes,
                    )
                    # Idempotence is important when re-running a partially completed import.
                    with JobDatabase.get_database(
                        slurmise.configuration.db_filename
                    ) as db:
                        db.record(job, ignore_existing_job=True)
                print(
                    f"{job_id}: size_gib={size} memory_mib={memory:.2f} runtime_minutes={minutes:.2f} {'recorded or already present' if args.write else 'dry run'}"
                )
            except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
                failed = True
                print(f"{job_id}: skipped: {exc}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())

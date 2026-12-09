# Ephys Slurmise shadow pilot

This first pass logs predictions only; it does not change Slurm requests, record
completed jobs automatically, train a model, or cover imaging. It is disabled
unless `U19_SLURMISE_TOML` is set in the cron environment. Install Slurmise in
the pipeline's Python environment before enabling it. No cluster installation
or accounting access is assumed.

Example configuration (replace `base_dir` with a persistent writable path):

```toml
[slurmise]
base_dir = "/path/to/slurmise-ephys"

[slurmise.job.ephys.variables]
size_gib = {type = "numeric"}

[slurmise.job.ephys.memory]
default = 81920 # MB; replace with the desired conservative fallback

[slurmise.job.ephys.runtime]
default = 1800 # minutes
```

For each Spock ephys submission, the pipeline sums `*.ap.bin` files directly in
the probe directory and logs the input and estimate as `slurmise_ephys` JSON.
Missing files, a missing dependency, or prediction errors are logged and do not
block submission. The actual request and paramset overrides remain unchanged.
The log's pipeline job ID can be joined to the stored Slurm ID. Verify probe
paths and representative file layouts before relying on these features.

To populate the model, collect successful jobs' Slurm IDs, AP sizes, peak memory
and elapsed time using Spock accounting, validate the accounting units and step
selection, then import them using Slurmise `raw-record` and fit with
`slurmise update-model --job-name ephys`. See the upstream
[recording tutorial](https://princetonuniversity.github.io/slurmise/lessons/01_single_job/lesson.html)
for the command syntax and units. Compare predictions against held-out jobs
before considering automatic requests; missing models return configured defaults.
Automated, retryable accounting ingestion remains future work.

## Import reviewed historical jobs

`slurmise_ephys_backfill.py` can read Spock's `sacct` and import historical
measurements. Prepare a CSV with `slurm_id,size_gib`, using only known Spock
**ephys** jobs and the size in GiB of the same AP files used for prediction.
The `recording_process.Processing` table contains `job_id`, `slurm_id` and
`recording_process_pre_path`; join to `Processing.EphysParams` to select ephys
jobs, and verify cluster and input paths separately. The current Slurm ID may
have been replaced on reruns, and accounting may have expired. Do not infer
that a Slurm ID belongs to Spock solely from the table.

On Spock, with Slurmise installed and the same TOML/database as predictions:

```bash
python -m u19_pipeline.automatic_job.slurmise_ephys_backfill --toml /path/slurmise.toml --csv reviewed_jobs.csv
python -m u19_pipeline.automatic_job.slurmise_ephys_backfill --toml /path/slurmise.toml --csv reviewed_jobs.csv --write
slurmise --toml /path/slurmise.toml update-model --job-name ephys
```

The first command is a dry run. The importer requires a successful parent and
batch step, uses parent elapsed time and batch MaxRSS, skips incomplete records,
and is safe to repeat for existing IDs. It assumes the batch step represents the
full processing workload: validate that assumption against real `sacct` and
jobstats output before importing. In particular, separate `srun` steps and
multi-process or multi-node usage may not be represented by batch MaxRSS. Run
one importer at a time and check filesystem locking. This does not validate the
provenance of the CSV or automatically export records from DataJoint.

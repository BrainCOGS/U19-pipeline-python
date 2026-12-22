#!/bin/bash
# Works through the NWB export queue, then exits. Rollout: docs/nwb_rollout.md

CRON_JOB_NAME="call_cronjob_nwb_export.sh"
CRON_FAILURE_HELPER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/." && pwd)"
source "$CRON_FAILURE_HELPER_DIR/cron_failure_handler.sh"

# Startup files aren't errexit-safe; a nonzero status there isn't a job failure.
cron_failure_pause
source /home/u19prod@pu.win.princeton.edu/.bashrc
source /home/u19prod@pu.win.princeton.edu/.bash_profile
# Failure notifications use this environment; the export has its own below.
conda activate U19-pipeline_python_env3
cron_failure_resume

cd "/home/u19prod@pu.win.princeton.edu/Datajoint_projs/U19-pipeline_python/"
cron_git_pull

# NWB_DANDI_KEY_HEX, shared with the website. Only DANDI uploads need it.
NWB_ENV_FILE="/home/u19prod@pu.win.princeton.edu/.config/u19/nwb_export.env"
if [ -f "$NWB_ENV_FILE" ]; then
    set -a
    source "$NWB_ENV_FILE"
    set +a
fi

# The nwb extra conflicts with the pipeline extra, so it can't share an environment.
export UV_PROJECT_ENVIRONMENT="/home/u19prod@pu.win.princeton.edu/uv_envs/nwb_export"
uv sync --quiet --frozen --no-dev --extra nwb --python 3.13
export PATH="$UV_PROJECT_ENVIRONMENT/bin:$PATH"
python -m u19_pipeline.automatic_job.cronjob_nwb_export_enhanced --until-idle

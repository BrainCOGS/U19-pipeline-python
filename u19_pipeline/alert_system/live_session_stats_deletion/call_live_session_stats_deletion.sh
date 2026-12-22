#!/bin/bash
CRON_JOB_NAME="call_live_session_stats_deletion.sh"
CRON_FAILURE_HELPER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../automatic_job" && pwd)"
source "$CRON_FAILURE_HELPER_DIR/cron_failure_handler.sh"
echo $(pwd)

# Startup files aren't errexit-safe; a nonzero status there isn't a job failure.
cron_failure_pause
source /home/u19prod@pu.win.princeton.edu/.bashrc
source /home/u19prod@pu.win.princeton.edu/.bash_profile
conda activate U19-pipeline_python_env3
cron_failure_resume

cd "/home/u19prod@pu.win.princeton.edu/Datajoint_projs/U19-pipeline_python/"
python ./u19_pipeline/alert_system/live_session_stats_deletion/cronjob_live_session_stats_deletion.py

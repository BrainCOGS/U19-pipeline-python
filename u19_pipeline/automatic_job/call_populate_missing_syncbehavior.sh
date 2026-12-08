#!/bin/bash

CRON_JOB_NAME="call_populate_missing_syncbehavior.sh"
CRON_FAILURE_HELPER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/." && pwd)"
source "$CRON_FAILURE_HELPER_DIR/cron_failure_handler.sh"

echo $(pwd)

# Sources u19prod's ~/.bashrc and ~/.bash_profile, activates conda (default)
# or checks the uv .venv (U19_CRON_ENV=uv), and cds into the checkout.
source "$(dirname "${BASH_SOURCE[0]}")/../cron_env.sh"
u19_cron_python ./u19_pipeline/automatic_job/populate_missing_syncbehavior_ephys.py

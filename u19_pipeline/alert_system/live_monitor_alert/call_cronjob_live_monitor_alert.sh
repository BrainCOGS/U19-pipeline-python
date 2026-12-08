#!/bin/bash

CRON_JOB_NAME="call_cronjob_live_monitor_alert.sh"
CRON_FAILURE_HELPER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../automatic_job" && pwd)"
source "$CRON_FAILURE_HELPER_DIR/cron_failure_handler.sh"

echo $(pwd)

# Sources u19prod's ~/.bashrc and ~/.bash_profile, activates conda (default)
# or checks the uv .venv (U19_CRON_ENV=uv), and cds into the checkout.
source "$(dirname "${BASH_SOURCE[0]}")/../../cron_env.sh"
u19_cron_python ./u19_pipeline/alert_system/live_monitor_alert/cronjob_live_monitor_alert.py

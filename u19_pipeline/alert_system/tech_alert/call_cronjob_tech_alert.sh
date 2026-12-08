#!/bin/bash

CRON_JOB_NAME="call_cronjob_tech_alert.sh"
CRON_FAILURE_HELPER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../automatic_job" && pwd)"
source "$CRON_FAILURE_HELPER_DIR/cron_failure_handler.sh"

echo $(pwd)

# Sources u19prod's ~/.bashrc and ~/.bash_profile, activates conda (default)
# or checks the uv .venv (U19_CRON_ENV=uv), and cds into the checkout.
source "$(dirname "${BASH_SOURCE[0]}")/../../cron_env.sh"
u19_cron_python ./u19_pipeline/alert_system/tech_alert/tech_alert.py
u19_cron_python ./u19_pipeline/alert_system/locked_tables_alert/cronjob_locked_tables_alert.py
u19_cron_python ./u19_pipeline/alert_system/schedule_check_alert/cronjob_schedule_check.py

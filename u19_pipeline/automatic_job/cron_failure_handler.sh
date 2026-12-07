#!/bin/bash
# Source before setup so initialization and command failures are reported too.
cron_failure_report() {
    local status=$1 command=$2
    trap - ERR
    set +e
    local python_bin="${CRON_NOTIFICATION_PYTHON:-/home/u19prod@pu.win.princeton.edu/anaconda3/envs/U19-pipeline_python_env3/bin/python}"
    if [ ! -x "$python_bin" ]; then python_bin=python; fi
    "$python_bin" "$CRON_FAILURE_HELPER_DIR/cron_failure_notification.py" "$CRON_JOB_NAME" "$status" "$command" || \
        printf 'Failed to send cron failure notification for %s\n' "$CRON_JOB_NAME" >&2
    exit "$status"
}
trap 'cron_failure_report "$?" "$BASH_COMMAND"' ERR
set -E -e

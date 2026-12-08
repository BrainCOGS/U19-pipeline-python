#!/bin/bash
# Source before setup so initialization and command failures are reported too.
#
# Shell startup files (.bashrc, .bash_profile, conda's hook) are not written for
# errexit: a harmless nonzero status in them (e.g. `killall ssh-agent` with no
# agent running) would abort the job. Wrap them in cron_failure_pause and
# cron_failure_resume.
CRON_FAILURE_CONDA_ENV="U19-pipeline_python_env3"
CRON_FAILURE_DATAJOINT_PIN="datajoint==0.14.10"

cron_failure_python() {
    # Print the command (one word per line) that runs the notification helper.
    if [ -n "${CRON_NOTIFICATION_PYTHON:-}" ]; then
        printf '%s\n' "$CRON_NOTIFICATION_PYTHON"
        return
    fi
    local candidate
    for candidate in \
        "${CONDA_PREFIX:+$CONDA_PREFIX/bin/python}" \
        "/home/u19prod@pu.win.princeton.edu/anaconda3/envs/$CRON_FAILURE_CONDA_ENV/bin/python" \
        "$HOME/anaconda3/envs/$CRON_FAILURE_CONDA_ENV/bin/python" \
        "$HOME/miniconda3/envs/$CRON_FAILURE_CONDA_ENV/bin/python"; do
        if [ -n "$candidate" ] && [ -x "$candidate" ] &&
            "$candidate" -c 'import datajoint' >/dev/null 2>&1; then
            printf '%s\n' "$candidate"
            return
        fi
    done
    if [ -z "${DEV_NOTIFICATIONS_WEBHOOK:-}" ] && command -v uv >/dev/null 2>&1; then
        # The helper only needs DataJoint to look up the webhook.
        printf '%s\n' uv run --no-project --with "$CRON_FAILURE_DATAJOINT_PIN" python
        return
    fi
    command -v python3 >/dev/null 2>&1 && echo python3 || echo python
}

cron_failure_report() {
    local status=$1 command=$2
    trap - ERR
    set +e
    printf 'Cron job %s failed (exit %s): %s\n' "$CRON_JOB_NAME" "$status" "$command" >&2
    local -a python_cmd
    mapfile -t python_cmd < <(cron_failure_python)
    "${python_cmd[@]}" "$CRON_FAILURE_HELPER_DIR/cron_failure_notification.py" "$CRON_JOB_NAME" "$status" "$command" || \
        printf 'Failed to send cron failure notification for %s\n' "$CRON_JOB_NAME" >&2
    exit "$status"
}

cron_failure_pause() {
    trap - ERR
    set +e +E
}

cron_failure_resume() {
    set -E -e
    trap 'cron_failure_report "$?" "$BASH_COMMAND"' ERR
}

cron_failure_resume

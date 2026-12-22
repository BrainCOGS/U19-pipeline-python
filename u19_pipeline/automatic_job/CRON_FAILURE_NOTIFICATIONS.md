# Cron failure notifications

The cron wrappers send failed command exits to the `dev_notifications`
webhook in `lab.SlackWebhooks`. Deploy the Python repository before deploying
the MATLAB wrapper, which sources the shared handler from the Python repository.
The scripts continue to use the existing crontab and log redirections.

Wrappers put `.bashrc`, `.bash_profile` and `conda activate` between
`cron_failure_pause` and `cron_failure_resume`. Startup files aren't written
for `set -e`, and a harmless nonzero status in them (such as `killall
ssh-agent` with no agent running) would otherwise abort the job and report a
failure. The same applies to any new wrapper that sources the handler.

When a command fails, the handler writes it and its exit status to the cron
log, then looks up the webhook with the first of these interpreters it finds:
`CRON_NOTIFICATION_PYTHON` if set, then the U19 conda environment's Python
(`$CONDA_PREFIX`, or `anaconda3`/`miniconda3/envs/U19-pipeline_python_env3`
under u19prod's home) if it can import DataJoint, then `uv run --no-project
--with datajoint==0.14.10 python` when `uv` is on `PATH`. The lookup needs only
DataJoint, not the `u19_pipeline` package. To report failures when DataJoint
or its configuration is unavailable, set `DEV_NOTIFICATIONS_WEBHOOK` in the
cron environment to a Slack incoming webhook for #dev-notifications. Keep the
URL in a protected deployment configuration, never in the repository. If Slack
or the webhook lookup is unavailable, the handler records the notification
failure in the cron log and preserves the original exit status.

The rig maintenance checker deliberately exits nonzero for overdue maintenance;
those runs also produce a failure notification. The 3 a.m. alert's individual
jobs already notify dev_notifications directly and continue after an exception.

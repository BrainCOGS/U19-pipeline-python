# Cron failure notifications

The cron wrappers send failed command exits to the `dev_notifications`
webhook in `lab.SlackWebhooks`. Deploy the Python repository before deploying
the MATLAB wrapper, which sources the shared handler from the Python repository.
The scripts continue to use the existing crontab and log redirections.

The handler uses the U19 conda environment's Python to look up the webhook.
If that interpreter is installed elsewhere, set `CRON_NOTIFICATION_PYTHON` in
the cron environment to its absolute path. To report failures when DataJoint
or its configuration is unavailable, set `DEV_NOTIFICATIONS_WEBHOOK` in the
cron environment to a Slack incoming webhook for #dev-notifications. Keep the
URL in a protected deployment configuration, never in the repository. If Slack
or the webhook lookup is unavailable, the handler records the notification
failure in the cron log and preserves the original exit status.

The rig maintenance checker deliberately exits nonzero for overdue maintenance;
those runs also produce a failure notification. The 3 a.m. alert's individual
jobs already notify dev_notifications directly and continue after an exception.

"""Report cron failures using the existing dev_notifications webhook."""

import json
import os
from pathlib import Path
import socket
import sys
from urllib.request import Request, urlopen


def lookup_webhook():
    """Read the dev_notifications webhook from lab.SlackWebhooks.

    Only DataJoint is needed, not ``u19_pipeline`` (whose imports pull in scipy,
    astropy, ...), so the fallback ``uv run --with datajoint==...`` interpreter
    in cron_failure_handler.sh can run it.
    """
    # DataJoint loads the deployment's dj_local_conf.json from the working
    # directory on import, so change to the repository root first.
    os.chdir(Path(__file__).resolve().parents[2])
    import datajoint as dj

    schema = dj.config["custom"]["database.prefix"] + "lab"
    rows = (
        dj.conn()
        .query(
            f"SELECT webhook_url FROM `{schema}`.`#slack_webhooks` WHERE webhook_name = %s",
            args=("dev_notifications",),
        )
        .fetchall()
    )
    if len(rows) != 1:
        raise LookupError(
            f"expected one dev_notifications webhook in {schema}, got {len(rows)}"
        )
    return rows[0][0]


def main(job, status, command):
    webhook = os.environ.get("DEV_NOTIFICATIONS_WEBHOOK")
    if not webhook:
        webhook = lookup_webhook()
    if status == "warning":
        # A problem that doesn't stop the job (cron_failure_warn).
        message = (
            f":warning: Cron job *{job}* on {socket.gethostname()}: {command}\n"
            "The job continues. See the cron log for details."
        )
    else:
        message = (
            f":rotating_light: Cron job *{job}* failed on {socket.gethostname()} "
            f"(exit {status}).\nCommand: `{command}`\nSee the cron log for details."
        )
    request = Request(
        webhook,
        data=json.dumps({"text": message}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=15) as response:
        if response.status != 200:
            raise RuntimeError(f"Slack returned HTTP {response.status}")


if __name__ == "__main__":
    main(*sys.argv[1:])

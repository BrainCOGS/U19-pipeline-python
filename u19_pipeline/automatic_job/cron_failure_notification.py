"""Report cron failures using the existing dev_notifications webhook."""

import json
import os
from pathlib import Path
import socket
import sys
from urllib.request import Request, urlopen


def main(job, status, command):
    webhook = os.environ.get("DEV_NOTIFICATIONS_WEBHOOK")
    if not webhook:
        # DataJoint loads the deployment's configuration from the repository root.
        root = Path(__file__).resolve().parents[2]
        os.chdir(root)
        sys.path.insert(0, str(root))
        import u19_pipeline.lab as lab

        webhook = (lab.SlackWebhooks & {"webhook_name": "dev_notifications"}).fetch1(
            "webhook_url"
        )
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

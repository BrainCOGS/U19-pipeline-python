"""Exit codes and Slack alert of the rig maintenance checker.

The cron wrapper reports any non-zero exit to Slack as a failed job, so the
checker must exit 0 whenever it ran and delivered its alert, overdue items or
not, and non-zero only when the check itself or the Slack alert failed.
"""

import importlib
import logging
import sys
import types
from unittest.mock import MagicMock

import numpy as np
import pytest
import requests

PACKAGE = "u19_pipeline.alert_system.rig_maintenance"
MODULE = f"{PACKAGE}.check_rig_maintenance"
WEBHOOK_SECRET_PATH = "/services/T000/B000/not-a-real-secret"
WEBHOOK_URL = f"https://hooks.example{WEBHOOK_SECRET_PATH}"

OVERDUE_ITEM = {
    "location": "165A-miniVR-T-1",
    "maintenance_type": "Reward line replacement (left)",
    "status": "OVERDUE",
    "last_maintenance": "2026-10-23",
    "interval_days": 30,
    "next_due": "2026-11-22",
    "days_until_due": None,
    "days_overdue": 17,
}
UPCOMING_ITEM = {
    "location": "165A-miniVR-T-4",
    "maintenance_type": "Sphere replacement",
    "status": "UPCOMING",
    "last_maintenance": "2026-09-18",
    "interval_days": 90,
    "next_due": "2026-12-17",
    "days_until_due": 8,
    "days_overdue": None,
}
NO_RECORD_ITEM = {
    "location": "185A-Rig1",
    "maintenance_type": "Sphere replacement",
    "status": "NO_RECORD",
    "last_maintenance": None,
    "interval_days": 90,
    "next_due": None,
    "days_until_due": None,
    "days_overdue": None,
}


@pytest.fixture
def crm(monkeypatch, tmp_path):
    # The real lab/rig_maintenance/scheduler modules declare dj.schema at
    # import time and need a database; main() only reaches them through
    # lab.SlackWebhooks and check_overdue_maintenance, which tests replace.
    import u19_pipeline

    for name in ("lab", "rig_maintenance", "scheduler"):
        fake = types.ModuleType(f"u19_pipeline.{name}")
        monkeypatch.setitem(sys.modules, f"u19_pipeline.{name}", fake)
        monkeypatch.setattr(u19_pipeline, name, fake, raising=False)
    monkeypatch.setenv("U19_PIPELINE_LOG_DIR", str(tmp_path))

    # Import a fresh copy bound to the fakes, and drop it afterwards so no
    # later test gets it from sys.modules or the package attribute.
    package = importlib.import_module(PACKAGE)
    saved_module = sys.modules.pop(MODULE, None)
    had_attr = hasattr(package, "check_rig_maintenance")
    saved_attr = getattr(package, "check_rig_maintenance", None)
    rig_logger = logging.getLogger("rig_maintenance")
    saved_logger = (rig_logger.handlers[:], rig_logger.level, rig_logger.propagate)
    rig_logger.handlers = []

    module = importlib.import_module(MODULE)
    module.lab.SlackWebhooks = slack_webhooks_table(np.array([WEBHOOK_URL]))
    monkeypatch.setattr(module.su, "send_slack_notification", MagicMock())
    try:
        yield module
    finally:
        for handler in rig_logger.handlers:
            handler.close()
        rig_logger.handlers, level, rig_logger.propagate = saved_logger
        rig_logger.setLevel(level)
        if saved_module is None:
            sys.modules.pop(MODULE, None)
        else:
            sys.modules[MODULE] = saved_module
        if had_attr:
            package.check_rig_maintenance = saved_attr
        elif hasattr(package, "check_rig_maintenance"):
            delattr(package, "check_rig_maintenance")


def slack_webhooks_table(fetch_result=None, fetch_error=None):
    table = MagicMock()
    fetch = table.__and__.return_value.fetch
    fetch.return_value = fetch_result
    fetch.side_effect = fetch_error
    return table


def run_main(module):
    with pytest.raises(SystemExit) as excinfo:
        module.main()
    return excinfo.value.code


def sent_message(module):
    module.su.send_slack_notification.assert_called_once()
    webhook_url, message = module.su.send_slack_notification.call_args.args
    assert webhook_url == WEBHOOK_URL
    return message


def log_text(tmp_path):
    return "".join(p.read_text() for p in tmp_path.glob("rig_maintenance_check_*.log"))


@pytest.mark.parametrize(
    "items",
    [[OVERDUE_ITEM], [UPCOMING_ITEM], [NO_RECORD_ITEM], [OVERDUE_ITEM, NO_RECORD_ITEM]],
    ids=["overdue", "upcoming", "no-record", "overdue-and-no-record"],
)
def test_items_needing_attention_alert_and_exit_zero(crm, monkeypatch, items):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: items)

    assert run_main(crm) == 0
    message = sent_message(crm)
    assert f"{len(items)} rigs" in message["text"]
    body = message["blocks"][0]["text"]["text"]
    for item in items:
        assert f"• {item['location']}" in body


def test_message_sections_per_status(crm):
    items = [OVERDUE_ITEM, UPCOMING_ITEM, NO_RECORD_ITEM, dict(OVERDUE_ITEM)]
    body = crm.create_slack_message(items, "2026-12-09")["blocks"][0]["text"]["text"]

    assert "*Overdue maintenance* rigs (1):\n• 165A-miniVR-T-1\n" in body
    assert "window* rigs (1):\n• 165A-miniVR-T-4\n" in body
    assert "*Maintenance never recorded* rigs (1):\n• 185A-Rig1\n" in body


def test_nothing_overdue_sends_up_to_date_and_exits_zero(crm, monkeypatch):
    monkeypatch.setattr(crm, "check_overdue_maintenance", list)

    assert run_main(crm) == 0
    assert "up to date" in sent_message(crm)["text"]


def test_check_error_exits_nonzero(crm, monkeypatch):
    def broken_check():
        raise RuntimeError("database unreachable")

    monkeypatch.setattr(crm, "check_overdue_maintenance", broken_check)

    assert run_main(crm) == 1
    crm.su.send_slack_notification.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        requests.HTTPError(f"404 Client Error: Not Found for url: {WEBHOOK_URL}"),
        requests.ConnectionError(
            "HTTPSConnectionPool(host='hooks.example', port=443): Max retries "
            f"exceeded with url: {WEBHOOK_SECRET_PATH}"
        ),
    ],
    ids=["http-error", "connection-error"],
)
def test_slack_send_failure_exits_nonzero_without_logging_webhook(
    crm, monkeypatch, tmp_path, capsys, error
):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: [OVERDUE_ITEM])
    crm.su.send_slack_notification.side_effect = error

    assert run_main(crm) == 1
    logged = log_text(tmp_path) + capsys.readouterr().out
    assert "Failed to send Slack notification" in logged
    assert type(error).__name__ in logged
    assert "/services/" not in logged
    assert "not-a-real-secret" not in logged


def test_missing_webhook_exits_nonzero(crm, monkeypatch, tmp_path):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: [OVERDUE_ITEM])
    crm.lab.SlackWebhooks = slack_webhooks_table(np.array([], dtype=object))

    assert run_main(crm) == 1
    crm.su.send_slack_notification.assert_not_called()
    assert "No webhook named 'rigs_issues_and_troubleshooting'" in log_text(tmp_path)


def test_webhook_lookup_db_error_is_not_reported_as_missing(crm, monkeypatch, tmp_path):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: [OVERDUE_ITEM])
    crm.lab.SlackWebhooks = slack_webhooks_table(
        fetch_error=ConnectionError("Lost connection to MySQL server")
    )

    assert run_main(crm) == 1
    crm.su.send_slack_notification.assert_not_called()
    logged = log_text(tmp_path)
    assert "Lost connection to MySQL server" in logged
    assert "No webhook named" not in logged


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (f"for url: {WEBHOOK_URL}", "for url: <webhook>"),
        (f"with url: {WEBHOOK_SECRET_PATH}", "with url: <webhook>"),
        ("Read timed out", "Read timed out"),
    ],
)
def test_redact_webhook(crm, text, expected):
    assert crm.redact_webhook(text, WEBHOOK_URL) == expected


def test_redact_webhook_keeps_text_for_url_without_path(crm):
    assert crm.redact_webhook("a/b", "https://hooks.example/") == "a/b"

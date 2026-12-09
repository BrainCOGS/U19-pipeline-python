"""Exit codes of the rig maintenance checker.

The cron wrapper reports any non-zero exit to Slack as a failed job, so the
checker must exit 0 whenever it ran and delivered its alert, overdue items or
not, and non-zero only when the check itself or the Slack alert failed.
"""

import importlib
import logging
import sys
import types
from unittest.mock import MagicMock

import pytest

MODULE = "u19_pipeline.alert_system.rig_maintenance.check_rig_maintenance"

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
    # functions these tests replace.
    import u19_pipeline

    for name in ("lab", "rig_maintenance", "scheduler"):
        fake = types.ModuleType(f"u19_pipeline.{name}")
        monkeypatch.setitem(sys.modules, f"u19_pipeline.{name}", fake)
        monkeypatch.setattr(u19_pipeline, name, fake, raising=False)
    monkeypatch.delitem(sys.modules, MODULE, raising=False)
    monkeypatch.setenv("U19_PIPELINE_LOG_DIR", str(tmp_path))
    rig_logger = logging.getLogger("rig_maintenance")
    monkeypatch.setattr(rig_logger, "handlers", [])

    module = importlib.import_module(MODULE)
    monkeypatch.setattr(module, "get_slack_webhook", lambda: "https://hooks.example")
    monkeypatch.setattr(module.su, "send_slack_notification", MagicMock())
    yield module
    for handler in rig_logger.handlers:
        handler.close()


def run_main(module):
    with pytest.raises(SystemExit) as excinfo:
        module.main()
    return excinfo.value.code


@pytest.mark.parametrize(
    "items",
    [[OVERDUE_ITEM], [NO_RECORD_ITEM], [OVERDUE_ITEM, NO_RECORD_ITEM]],
    ids=["overdue", "no-record", "both"],
)
def test_overdue_items_alert_and_exit_zero(crm, monkeypatch, items):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: items)

    assert run_main(crm) == 0
    crm.su.send_slack_notification.assert_called_once()
    message = crm.su.send_slack_notification.call_args.args[1]
    assert "Rig Maintenance Alert" in message["text"]


def test_nothing_overdue_sends_up_to_date_and_exits_zero(crm, monkeypatch):
    monkeypatch.setattr(crm, "check_overdue_maintenance", list)

    assert run_main(crm) == 0
    crm.su.send_slack_notification.assert_called_once()
    message = crm.su.send_slack_notification.call_args.args[1]
    assert "up to date" in message["text"]


def test_check_error_exits_nonzero(crm, monkeypatch):
    def broken_check():
        raise RuntimeError("database unreachable")

    monkeypatch.setattr(crm, "check_overdue_maintenance", broken_check)

    assert run_main(crm) == 1
    crm.su.send_slack_notification.assert_not_called()


def test_slack_send_failure_exits_nonzero(crm, monkeypatch):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: [OVERDUE_ITEM])
    crm.su.send_slack_notification.side_effect = RuntimeError("404 Not Found")

    assert run_main(crm) == 1


def test_missing_webhook_exits_nonzero(crm, monkeypatch):
    monkeypatch.setattr(crm, "check_overdue_maintenance", lambda: [OVERDUE_ITEM])
    monkeypatch.setattr(crm, "get_slack_webhook", lambda: None)

    assert run_main(crm) == 1
    crm.su.send_slack_notification.assert_not_called()

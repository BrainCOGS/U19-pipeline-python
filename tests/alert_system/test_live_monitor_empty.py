from types import SimpleNamespace
from unittest.mock import MagicMock

from u19_pipeline.alert_system.live_monitor_alert import live_monitor_alert


def test_no_recent_sessions(monkeypatch):
    relation = MagicMock()
    relation.__and__.return_value = relation
    relation.fetch.return_value = []
    acquisition = SimpleNamespace(SessionStarted=relation)
    monkeypatch.setattr(live_monitor_alert.dj, "conn", lambda: None)
    monkeypatch.setattr(
        live_monitor_alert.dj,
        "create_virtual_module",
        lambda name, schema: acquisition if name == "acquisition" else None,
    )

    live_monitor_alert.main_live_monitor_alert()

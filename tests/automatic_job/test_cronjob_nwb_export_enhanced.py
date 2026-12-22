import importlib
import logging
from unittest.mock import Mock


def test_importing_nwb_cron_does_not_open_a_log(monkeypatch):
    open_log = Mock(side_effect=AssertionError("opened a log at import"))
    monkeypatch.setattr(logging, "FileHandler", open_log)

    module = importlib.import_module(
        "u19_pipeline.automatic_job.cronjob_nwb_export_enhanced"
    )

    assert callable(module.main)
    open_log.assert_not_called()

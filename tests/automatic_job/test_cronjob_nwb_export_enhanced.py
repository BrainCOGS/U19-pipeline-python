import importlib
import logging
from unittest.mock import Mock

import pytest


def test_importing_nwb_cron_does_not_open_a_log(monkeypatch):
    open_log = Mock(side_effect=AssertionError("opened a log at import"))
    monkeypatch.setattr(logging, "FileHandler", open_log)

    module = importlib.import_module(
        "u19_pipeline.automatic_job.cronjob_nwb_export_enhanced"
    )

    assert callable(module.main)
    open_log.assert_not_called()


def _cronjob(states):
    """A cron job whose queue shows the next of *states* each time it is read."""
    module = importlib.import_module(
        "u19_pipeline.automatic_job.cronjob_nwb_export_enhanced"
    )
    job = object.__new__(module.NwbExportCronjob)
    job.export_handler = Mock()
    job.waiting_jobs = Mock(side_effect=states)
    return job


def test_until_idle_stops_when_the_queue_is_empty():
    job = _cronjob([{7: 0}, {7: 1}, {7: 2}, {}])
    job.run_until_idle()
    assert job.export_handler.pipeline_handler_main.call_count == 3


def test_until_idle_leaves_a_queue_another_worker_holds():
    job = _cronjob([{7: 1}, {7: 1}])
    job.run_until_idle()
    job.export_handler.pipeline_handler_main.assert_called_once()


def test_until_idle_raises_errors_for_the_cron_wrapper():
    job = _cronjob([{7: 1}])
    job.export_handler.pipeline_handler_main.side_effect = RuntimeError("no database")
    with pytest.raises(RuntimeError, match="no database"):
        job.run_until_idle()

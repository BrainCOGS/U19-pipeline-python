"""The worker never uploads a file until its owner has asked for the upload.

The handler imports DataJoint tables that need a database, so these tests swap
in stand-ins for the table modules before importing it.
"""

import importlib
import sys
from unittest.mock import MagicMock

import pytest

import u19_pipeline
from u19_pipeline.nwb_export.dandi import upload_client
from u19_pipeline.nwb_export.dandi.instance import SERVERS
from u19_pipeline.nwb_export_enums import NwbExportStatusEnum as Status

HANDLER = "u19_pipeline.automatic_job.nwb_export_handler"
STAGES = (
    "process_data_validation",
    "process_nwb_conversion",
    "process_validation",
    "process_upload",
)


class FakeQueue:
    """active_jobs(): supports ``- {"status_id": ...}`` and ``fetch``."""

    def __init__(self, jobs):
        self.jobs = jobs

    def __sub__(self, restriction):
        status = restriction["status_id"]
        return FakeQueue([job for job in self.jobs if job["status_id"] != status])

    def fetch(self, as_dict):
        return self.jobs


@pytest.fixture
def worker(monkeypatch):
    # params_config reads the deployment's DataJoint settings at import.
    config = "u19_pipeline.automatic_job.params_config"
    monkeypatch.setitem(sys.modules, config, MagicMock(name=config))
    for name in ("acquisition", "nwb_production"):
        module = MagicMock(name=name)
        monkeypatch.setitem(sys.modules, f"u19_pipeline.{name}", module)
        monkeypatch.setattr(u19_pipeline, name, module, raising=False)
    monkeypatch.delitem(sys.modules, HANDLER, raising=False)
    module = importlib.import_module(HANDLER)
    # Registers the stub-backed module for removal when the test ends.
    monkeypatch.setitem(sys.modules, HANDLER, module)
    monkeypatch.setattr(module.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(module, "slack_utils", MagicMock())
    yield module
    sys.modules.pop(HANDLER, None)


def _run_pass(worker, monkeypatch, status):
    """One queue pass over a single job; returns the stages run and new statuses."""
    jobs = FakeQueue([{"nwb_job_id": 1, "status_id": int(status)}])
    monkeypatch.setattr(worker.nwb_production, "active_jobs", lambda: jobs)
    ran, moved = [], []
    for stage in STAGES:
        monkeypatch.setattr(
            worker.NwbExportHandler,
            stage,
            staticmethod(lambda _job, stage=stage: (ran.append(stage), (True, {}))[1]),
        )
    monkeypatch.setattr(
        worker.NwbExportHandler,
        "update_status_pipeline",
        staticmethod(lambda _key, _old, new, _info: moved.append(Status(new))),
    )
    worker.NwbExportHandler._process_active_jobs()
    return ran, moved


def test_validated_job_waits_for_review(worker, monkeypatch):
    assert _run_pass(worker, monkeypatch, Status.VALIDATION) == ([], [])


def test_validation_ends_in_review(worker, monkeypatch):
    ran, moved = _run_pass(worker, monkeypatch, Status.PROCESSING)
    assert ran == ["process_validation"]
    assert moved == [Status.VALIDATION]


def test_only_a_requested_upload_uploads(worker, monkeypatch):
    uploading = [
        status
        for status in Status
        if "process_upload" in _run_pass(worker, monkeypatch, status)[0]
    ]
    assert uploading == [Status.UPLOAD]


@pytest.mark.parametrize(
    ("requested", "message"),
    [
        ([], "No DANDI dandiset was chosen"),
        ([{"dandiset_id": "000123", "dandi_instance": None}], "requested for the None"),
        (
            [{"dandiset_id": "000123", "dandi_instance": "production"}],
            "uploads to sandbox",
        ),
    ],
)
def test_upload_needs_a_dandiset_on_this_server(
    worker, monkeypatch, requested, message
):
    client = MagicMock()
    monkeypatch.setattr(upload_client, "DandiUploadClient", client)
    tables = worker.nwb_production
    tables.dandi_server.return_value = SERVERS["sandbox"]
    row = tables.NwbExportJobDandi.__and__.return_value
    row.fetch.return_value = requested

    ok, error = worker.NwbExportHandler.process_upload(
        {"nwb_job_id": 1, "user_id": "tester", "output_filepath": "/x.nwb"}
    )

    assert not ok
    assert message in error["error_message"]
    client.assert_not_called()


def test_upload_goes_to_the_chosen_dandiset(worker, monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(upload_client, "DandiUploadClient", client)
    tables = worker.nwb_production
    tables.dandi_server.return_value = SERVERS["sandbox"]
    tables.get_dandi_api_key.return_value = "key"
    tables.NwbExportJobDandi.__and__.return_value.fetch.return_value = [
        {"dandiset_id": "000123", "dandi_instance": "sandbox"}
    ]

    ok, _ = worker.NwbExportHandler.process_upload(
        {"nwb_job_id": 1, "user_id": "tester", "output_filepath": "/x.nwb"}
    )

    assert ok
    client.assert_called_once_with(api_key="key", dandiset_id="000123", sandbox=True)

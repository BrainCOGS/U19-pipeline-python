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
    uploads = [
        {"dandiset_id": "000123", "dandi_instance": "sandbox", "upload_status": done}
        for done in (0, 1)
    ]
    monkeypatch.setattr(worker, "_dandi_uploads", lambda _job: uploads)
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


def _upload(worker, monkeypatch, rows):
    """process_upload with these DANDI rows and a key saved for each server."""
    client = MagicMock()
    monkeypatch.setattr(upload_client, "DandiUploadClient", client)
    tables = worker.nwb_production
    tables.NwbExportJobDandi.__and__.return_value.fetch.return_value = [
        {
            "dandiset_id": f"00000{number}",
            "upload_status": done,
            "dandi_instance": server,
        }
        for number, (server, done) in enumerate(rows, start=1)
    ]
    tables.get_dandi_api_key.side_effect = lambda _user, server: f"{server.name}-key"
    tables.update_job_status.side_effect = lambda *_args, also, **_kwargs: also()
    job = {"nwb_job_id": 1, "user_id": "tester", "output_filepath": __file__}
    return worker.NwbExportHandler.process_upload(job), client


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [(None, 0)],
        [("unknown", 0)],
        [("staging", 0)],
        [("sandbox", 1)],
        [("sandbox", 0), ("production", 0)],
    ],
)
def test_upload_needs_one_request_to_a_known_server(worker, monkeypatch, rows):
    (ok, error), client = _upload(worker, monkeypatch, rows)
    assert not ok
    assert "known DANDI server" in error["error_message"]
    client.assert_not_called()


@pytest.mark.parametrize("server", ["sandbox", "production"])
def test_upload_uses_the_recorded_server_and_its_key(worker, monkeypatch, server):
    """An upload finished on the other server changes nothing."""
    other = {"sandbox": "production", "production": "sandbox"}[server]
    rows = [(other, 1), ("unknown", 0), (server, 0)]
    (ok, _), client = _upload(worker, monkeypatch, rows)
    assert ok
    client.assert_called_once_with(
        api_key=f"{server}-key", dandiset_id="000003", sandbox=server == "sandbox"
    )
    recorded = worker.nwb_production.NwbExportJobDandi.return_value.update1.call_args
    assert recorded.args[0]["dandi_instance"] == server


def test_a_key_of_the_other_server_is_not_used(worker, monkeypatch):
    worker.nwb_production.get_dandi_api_key = lambda _user, _server: None
    client = MagicMock()
    monkeypatch.setattr(upload_client, "DandiUploadClient", client)
    row = {"dandiset_id": "000001", "upload_status": 0, "dandi_instance": "production"}
    monkeypatch.setattr(worker, "_dandi_uploads", lambda _job: [row])
    job = {"nwb_job_id": 1, "user_id": "tester", "output_filepath": __file__}
    ok, error = worker.NwbExportHandler.process_upload(job)
    assert not ok
    assert "No DANDI (public archive) API key" in error["error_message"]
    client.assert_not_called()

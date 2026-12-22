"""The manual runner follows the worker's review rule and source selections."""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import u19_pipeline
from u19_pipeline.nwb_export_enums import NwbExportStatusEnum as Status

SCRIPT = Path(__file__).parents[2] / "scripts" / "run_nwb_export.py"


@pytest.fixture
def runner(monkeypatch):
    """The script with stand-ins for everything that needs a database."""
    for name in ("nwb_production", "nwb_production_utils", "automatic_job"):
        module = MagicMock(name=name)
        monkeypatch.setitem(sys.modules, f"u19_pipeline.{name}", module)
        monkeypatch.setattr(u19_pipeline, name, module, raising=False)
    handler = "u19_pipeline.automatic_job.nwb_export_handler"
    monkeypatch.setitem(sys.modules, handler, MagicMock())
    converter = "tank_lab_to_nwb.convert_towers_task.towersnwbconverter"
    for name in ("tank_lab_to_nwb", converter.rpartition(".")[0], converter):
        monkeypatch.setitem(sys.modules, name, MagicMock())
    monkeypatch.setattr(
        "u19_pipeline.nwb_production_utils.validate_behavior_data_exists",
        lambda _key: (True, ""),
    )

    spec = importlib.util.spec_from_file_location("run_nwb_export", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    monkeypatch.setattr(script, "_run_conversion_to_file", MagicMock(return_value=0.1))
    return script


def _run(monkeypatch, runner, *, validation=(True, {}), **fields):
    """Run one queued job; returns the statuses it moved through."""
    job = {
        "nwb_job_id": 1,
        "status_id": int(Status.QUEUED),
        "subject_fullname": "tester_mouse",
        "session_date": "2026-01-01",
        "session_number": 0,
        "output_filepath": "/x.nwb",
        **fields,
    }
    tables = sys.modules["u19_pipeline.nwb_production"]
    tables.NwbExportJob.__and__.return_value.fetch1.return_value = job
    handler = sys.modules["u19_pipeline.automatic_job.nwb_export_handler"]
    handler.NwbExportHandler.process_validation.return_value = validation
    moved = []
    monkeypatch.setattr(
        tables, "update_job_status", lambda _key, status, **_error: moved.append(status)
    )
    try:
        runner.run(job_id=1, virmen_file=None, kilosort_dir=None, dry_run=False)
    except SystemExit:
        moved.append("exit")
    return moved


def test_job_ends_in_review(monkeypatch, runner):
    assert _run(monkeypatch, runner) == [
        Status.DATA_VALIDATION,
        Status.PROCESSING,
        Status.VALIDATION,
    ]


def test_invalid_file_is_not_offered_for_review(monkeypatch, runner):
    moved = _run(monkeypatch, runner, validation=(False, {"error_message": "bad"}))
    assert moved == [
        Status.DATA_VALIDATION,
        Status.PROCESSING,
        Status.FAILED,
        "exit",
    ]


def test_selected_sources_are_refused(monkeypatch, runner):
    moved = _run(monkeypatch, runner, source_request={"source": "manual_paths"})
    assert moved == ["exit"]
    runner._run_conversion_to_file.assert_not_called()

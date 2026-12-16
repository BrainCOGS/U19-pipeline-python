"""Queuing a pupillometry job must survive a slurm file it cannot write to.

The queue cron writes ``slurm_pupillometry.slurm`` locally and copies it over the
copy on cup that spock reads. On 2026-12-09 every session failed with "Error while
generating/transfering pupillometry slurm file" and ``error_stack : None``: the cup
copy had been recreated by a ``git pull --autostash`` as another user, mode 644, so
``cp`` got "Permission denied" and its stderr only reached the cron log.

The handler's database imports are stubbed, so no database or cluster is needed.
"""

import importlib
import os
import sys
import types
from unittest import mock

import datajoint as dj
import pytest

import u19_pipeline.utils  # the real package, so its slack_utils can be stubbed

STUBBED_MODULES = (
    "u19_pipeline.lab",
    "u19_pipeline.utility",
    "u19_pipeline.acquisition",
    "u19_pipeline.pupillometry",
    "u19_pipeline.utils.slack_utils",
    "u19_pipeline.automatic_job.recording_handler",
)

COPY_ERROR = "Error while generating/transfering pupillometry slurm file"

needs_non_root = pytest.mark.skipif(
    hasattr(os, "geteuid") and os.geteuid() == 0,
    reason="root ignores file permissions",
)


def _import_handler():
    element_interface = types.ModuleType("element_interface")
    element_interface_utils = types.ModuleType("element_interface.utils")
    element_interface_utils.dict_to_uuid = lambda d: None
    stubs = {
        "element_interface": element_interface,
        "element_interface.utils": element_interface_utils,
        **{name: mock.MagicMock() for name in STUBBED_MODULES},
    }
    saved_custom = dj.config.get("custom")
    dj.config["custom"] = {**(saved_custom or {}), "root_data_dir": "/tmp"}
    saved_modules = {name: sys.modules.get(name) for name in stubs}
    loaded_before = set(sys.modules)
    sys.modules.update(stubs)
    try:
        return importlib.import_module(
            "u19_pipeline.automatic_job.pupillometry_handler"
        )
    finally:
        dj.config["custom"] = saved_custom
        for name in set(sys.modules) - loaded_before:
            if name.startswith("u19_pipeline."):
                del sys.modules[name]
        for name, module in saved_modules.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


ph = _import_handler()
Handler = ph.PupillometryProcessingHandler
SUCCESS = ph.config.system_process["SUCCESS"]

SESSION = {
    "subject_fullname": "efonseca_ef756_act123",
    "session_date": "2025-08-28",
    "session_number": 0,
    "model_id": 2,
    "remote_path_video_file": "efonseca/efonseca_ef756_act123/20250828_g0/"
    "efonseca_ef756_act123_20250828_g0.mj2",
    "pupillometry_job_id": None,
    "pupil_diameter": None,
}


@pytest.fixture
def dirs(tmp_path, monkeypatch):
    local = tmp_path / "local"
    cup = tmp_path / "cup"
    local.mkdir()
    cup.mkdir()
    monkeypatch.setattr(Handler, "pupillometry_slurm_filepath", str(local))
    monkeypatch.setattr(Handler, "spock_slurm_filepath", str(cup) + "/")
    return local, cup


@pytest.fixture
def queue_env(tmp_path, dirs, monkeypatch):
    """Fake the tables, the Slack webhook and sbatch around check_pupillometry_sessions_queue."""
    custom = {
        "root_data_dir": [str(tmp_path / "raw")],
        "pupillometry_root_data_dir": [str(tmp_path / "raw"), str(tmp_path / "proc")],
    }
    monkeypatch.setitem(dj.config, "custom", custom)
    webhooks = dict.fromkeys(
        [
            "automation_pipeline_error_notification",
            "automation_pipeline_update_notification",
        ],
        "https://hooks.example/webhook",
    )
    monkeypatch.setattr(ph.config, "slack_webhooks_dict", webhooks)

    # Patch the handler's own references: if another test imported the real
    # modules first, the handler is bound to those and not to the import stubs.
    acquisition, pupillometry, slack = (
        mock.MagicMock(),
        mock.MagicMock(),
        mock.MagicMock(),
    )
    monkeypatch.setattr(ph, "acquisition", acquisition)
    monkeypatch.setattr(ph, "pupillometry", pupillometry)
    monkeypatch.setattr(ph, "slack_utils", slack)
    joined = acquisition.SessionVideo.__mul__.return_value
    joined.__and__.return_value.fetch.return_value = [dict(SESSION)]
    models = pupillometry.PupillometryModels.__and__.return_value
    models.fetch.return_value = [{"model_path": "video_models/model"}]

    queue = mock.Mock(return_value=(SUCCESS, "7932434", ""))
    monkeypatch.setattr(Handler, "queue_pupillometry_slurm_file", queue)
    return mock.Mock(
        update1=pupillometry.PupillometrySessionModelData.update1,
        slack=slack,
        queue=queue,
        dirs=dirs,
    )


@needs_non_root
def test_session_is_queued_when_the_cup_slurm_file_is_not_writable(queue_env):
    _, cup = queue_env.dirs
    stale = cup / "slurm_pupillometry.slurm"
    stale.write_text("#!/bin/bash\n# left over from an older job\n")
    stale.chmod(0o444)  # like the file the git pull left: owned by another user

    Handler.check_pupillometry_sessions_queue()

    queue_env.slack.send_slack_error_pupillometry_notification.assert_not_called()
    queue_env.queue.assert_called_once()
    assert "job_id_efonseca_ef756_act123_20250828_g0" in stale.read_text()
    queue_env.update1.assert_called_once()
    assert queue_env.update1.call_args.args[0]["pupillometry_job_id"] == "7932434"


@needs_non_root
def test_failed_copy_reports_why_in_slack(queue_env):
    _, cup = queue_env.dirs
    cup.chmod(0o555)  # nothing can be created in the destination directory
    try:
        Handler.check_pupillometry_sessions_queue()
    finally:
        cup.chmod(0o755)

    notify = queue_env.slack.send_slack_error_pupillometry_notification
    notify.assert_called_once()
    error_info = notify.call_args.args[1]
    assert error_info["error_message"] == COPY_ERROR
    assert error_info["error_exception"] is not None
    assert "Permission denied" in error_info["error_exception"]
    assert "slurm_pupillometry.slurm" in error_info["error_exception"]
    queue_env.queue.assert_not_called()
    assert queue_env.update1.call_args.args[0]["pupillometry_job_id"] == -1


@needs_non_root
def test_transfer_replaces_a_file_it_cannot_write(dirs):
    local, cup = dirs
    source = local / "slurm_pupillometry.slurm"
    source.write_text("new job\n")
    destination = cup / "slurm_pupillometry.slurm"
    destination.write_text("old job\n")
    destination.chmod(0o444)

    status, error_message = Handler.transfer_pupillometry_slurm_file(
        str(source), str(destination)
    )

    assert (status, error_message) == (SUCCESS, "")
    assert destination.read_text() == "new job\n"
    assert sorted(p.name for p in cup.iterdir()) == ["slurm_pupillometry.slurm"]


def test_transfer_creates_a_missing_destination(dirs):
    local, cup = dirs
    source = local / "slurm_pupillometry.slurm"
    source.write_text("new job\n")

    status, error_message = Handler.transfer_pupillometry_slurm_file(
        str(source), str(cup / "slurm_pupillometry.slurm")
    )

    assert (status, error_message) == (SUCCESS, "")
    assert (cup / "slurm_pupillometry.slurm").read_text() == "new job\n"


def test_transfer_to_a_missing_directory_reports_the_error(dirs):
    local, cup = dirs
    source = local / "slurm_pupillometry.slurm"
    source.write_text("new job\n")
    destination = cup / "no_such_dir" / "slurm_pupillometry.slurm"

    status, error_message = Handler.transfer_pupillometry_slurm_file(
        str(source), str(destination)
    )

    assert status != SUCCESS
    assert str(destination) in error_message
    assert "No such file or directory" in error_message


def test_missing_source_leaves_no_temporary_file(dirs):
    _, cup = dirs
    status, error_message = Handler.transfer_pupillometry_slurm_file(
        str(cup / "missing.slurm"), str(cup / "slurm_pupillometry.slurm")
    )

    assert status != SUCCESS
    assert "missing.slurm" in error_message
    assert list(cup.iterdir()) == []

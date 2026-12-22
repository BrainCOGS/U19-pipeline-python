"""
Test suite for NWB export handler system.

Tests are categorized by database dependency:
- @pytest.mark.no_db: Tests that don't require database connection
  Run with: pytest -m no_db

- @pytest.mark.db: Tests that write to a database
  Run with: pytest -m db --run-db
  They only run against a throwaway database on this host (loopback address and
  a "u19_test_" prefix), and remove the rows they add.

Tests cover:
- Job submission and status tracking
- Data validation across modalities
- DANDI credential management
- Status transitions and error handling
"""

import hashlib
from datetime import datetime
from unittest.mock import MagicMock, patch

import datajoint as dj
import pytest
from datajoint import jobs as jobs_module

from u19_pipeline.nwb_export.dandi.instance import server_for
from u19_pipeline.nwb_export_enums import NwbExportStatusEnum

USER = "nwb_db_test"
HASH = "0" * 64


def add_job(nwb, name="export", **fields):
    """Insert one job and return its key."""
    nwb.NwbExportJob.insert1(
        {
            "subject_fullname": "test_mouse",
            "session_date": "2026-02-24",
            "session_number": 1,
            "job_name": name,
            "user_id": USER,
            "status_id": int(NwbExportStatusEnum.QUEUED),
            "submission_timestamp": datetime.now(),
            "output_filepath": f"/data/nwb/{name}.nwb",
            "estimated_file_size_gb": 0.5,
            **fields,
        }
    )
    ids = (nwb.NwbExportJob & {"user_id": USER, "job_name": name}).fetch("nwb_job_id")
    return {"nwb_job_id": int(max(ids))}


@pytest.fixture
def job_key(nwb):
    return add_job(nwb)


@pytest.mark.no_db
class TestNwbExportStatusEnum:
    """Tests for NWB export status enumeration.

    No database required - only tests enum definitions.
    """

    def test_enum_defines_all_required_states(self):
        """Status enum contains all pipeline stages."""
        from u19_pipeline.nwb_export_enums import NwbExportStatusEnum

        required_states = {
            "QUEUED",
            "DATA_VALIDATION",
            "PROCESSING",
            "VALIDATION",
            "UPLOAD",
            "COMPLETED",
            "FAILED",
        }
        enum_values = {member.name for member in NwbExportStatusEnum}

        assert required_states.issubset(enum_values), (
            f"Missing states: {required_states - enum_values}"
        )

    def test_enum_has_numeric_values(self):
        """Each state has a numeric ID for database storage."""
        from u19_pipeline.nwb_export_enums import NwbExportStatusEnum

        for member in NwbExportStatusEnum:
            assert isinstance(member.value, (int, tuple)), (
                f"{member.name} has non-numeric value {member.value}"
            )

    def test_enum_ordered_by_pipeline_stage(self):
        """States ordered logically through pipeline."""
        from u19_pipeline.nwb_export_enums import NwbExportStatusEnum

        # QUEUED is first, COMPLETED/FAILED are terminal
        all_members = list(NwbExportStatusEnum)
        assert all_members[0].name == "QUEUED"
        assert all_members[-1].name in ["COMPLETED", "FAILED"]  # Terminal states


@pytest.mark.db
class TestNwbExportJobSchema:
    """The job table."""

    def test_job_creation_with_valid_session(self, nwb, job_key):
        """A job keeps its session and starts out queued."""
        job = (nwb.NwbExportJob & job_key).fetch1()
        assert job["status_id"] == NwbExportStatusEnum.QUEUED
        assert job["subject_fullname"] == "test_mouse"

    def test_job_has_auto_increment_id(self, nwb):
        """Two jobs for one session get their own increasing IDs."""
        first, second = add_job(nwb, "export_1"), add_job(nwb, "export_2")
        assert second["nwb_job_id"] > first["nwb_job_id"]

    def test_job_tracks_actual_file_size(self, nwb, job_key):
        """The size is written after conversion."""
        nwb.NwbExportJob.update1({**job_key, "actual_file_size_gb": 0.47})
        size = (nwb.NwbExportJob & job_key).fetch1("actual_file_size_gb")
        assert size == pytest.approx(0.47)


@pytest.mark.db
class TestNwbExportModalityTable:
    """The modalities of a job."""

    def test_associate_behavior_modality(self, nwb, job_key):
        row = {**job_key, "modality_name": "behavior", "modality_type": "towers_task"}
        nwb.NwbExportModality.insert1(row)
        assert (nwb.NwbExportModality & job_key).fetch1("modality_name") == "behavior"

    @pytest.mark.parametrize(
        ("name", "kind", "numbers"),
        [("ephys", "raw", "probe_numbers"), ("imaging", "processed", "fov_numbers")],
    )
    def test_associate_recording_modality(self, nwb, job_key, name, kind, numbers):
        row = {**job_key, "modality_name": name, "modality_type": kind}
        nwb.NwbExportModality.insert1({**row, numbers: "[0, 1, 2]"})
        saved = (nwb.NwbExportModality & job_key).fetch1()
        assert (saved["modality_type"], saved[numbers]) == (kind, "[0, 1, 2]")

    def test_support_multiple_modalities_per_job(self, nwb, job_key):
        names = {"behavior", "ephys", "imaging"}
        for name in names:
            row = {**job_key, "modality_name": name, "modality_type": "raw"}
            nwb.NwbExportModality.insert1(row)
        assert set((nwb.NwbExportModality & job_key).fetch("modality_name")) == names


PUBLIC, SANDBOX = server_for("production"), server_for("sandbox")


@pytest.mark.db
class TestDandiCredentialsTable:
    """DANDI keys and dandisets, which are kept per DANDI server."""

    @pytest.fixture(autouse=True)
    def _master_key(self, monkeypatch):
        monkeypatch.setenv("NWB_DANDI_KEY_HEX", "ab" * 32)

    def test_a_user_has_one_key_for_each_server(self, nwb):
        nwb.save_dandi_api_key(USER, "public-key", server=PUBLIC)
        nwb.save_dandi_api_key(USER, "old-sandbox-key", server=SANDBOX)
        nwb.save_dandi_api_key(USER, "sandbox-key", server=SANDBOX)
        assert nwb.get_dandi_api_key(USER, PUBLIC) == "public-key"
        assert nwb.get_dandi_api_key(USER, SANDBOX) == "sandbox-key"

    @pytest.mark.parametrize("server", [PUBLIC, SANDBOX, None])
    def test_a_key_is_never_used_with_another_server(self, nwb, server):
        """Neither way round, nor when nobody recorded its server."""
        nwb.save_dandi_api_key(USER, "made-up-key", server=server or SANDBOX)
        if server is None:
            key = {"user_id": USER, "dandi_api_key": "x", "dandi_instance": "unknown"}
            (nwb.DandiCredentials & {"user_id": USER}).delete_quick()
            nwb.DandiCredentials.insert1({**key, "created_timestamp": datetime.now()})
        for other in {PUBLIC, SANDBOX} - {server}:
            assert nwb.get_dandi_api_key(USER, other) is None

    def test_one_dandiset_id_can_be_on_both_servers(self, nwb):
        for server in (PUBLIC, SANDBOX):
            nwb.add_user_dandiset(USER, "000123", server, server.name, is_default=True)
        nwb.add_user_dandiset(USER, "000124", SANDBOX, is_default=True)
        nwb.remove_user_dandiset(USER, "000123", SANDBOX)
        [public] = nwb.list_user_dandisets(USER, PUBLIC)
        assert (public["description"], public["is_default"]) == ("production", 1)
        [sandbox] = nwb.list_user_dandisets(USER, SANDBOX)
        assert sandbox["dandiset_id"] == "000124"

    def test_credentials_are_encrypted(self, nwb):
        """Only the ciphertext is stored."""
        nwb.save_dandi_api_key(USER, "made-up-key", server=SANDBOX)
        stored = (nwb.DandiCredentials & {"user_id": USER}).fetch1("dandi_api_key")
        assert "made-up-key" not in stored

    def test_null_api_key_handling(self, nwb):
        row = {"user_id": USER, "dandi_api_key": None, "dandi_instance": "sandbox"}
        nwb.DandiCredentials.insert1({**row, "created_timestamp": datetime.now()})
        assert nwb.get_dandi_api_key(USER, SANDBOX) is None


@pytest.mark.db
class TestNwbExportLogStatus:
    """The audit trail of status changes."""

    def test_log_status_transition(self, nwb, job_key):
        """A status change updates the job and logs the old and new status."""
        nwb.update_job_status(job_key, NwbExportStatusEnum.DATA_VALIDATION)
        assert nwb.get_job_status(job_key)[0] == NwbExportStatusEnum.DATA_VALIDATION
        entry = (nwb.NwbExportLogStatus & job_key).fetch1()
        assert (entry["status_old"], entry["status_new"]) == (0, 1)

    def test_log_captures_error_on_failure(self, nwb, job_key):
        nwb.update_job_status(
            job_key,
            NwbExportStatusEnum.FAILED,
            error_message="Missing behavior trials",
            error_exception="ValueError: No trials found for session",
        )
        entry = (nwb.NwbExportLogStatus & job_key).fetch1()
        assert entry["error_message"] == "Missing behavior trials"
        job = (nwb.NwbExportJob & job_key).fetch1()
        assert job["completion_timestamp"] is not None

    def test_query_full_job_history(self, nwb, job_key):
        path = [1, 2, 3, 4, 5, 6]
        for status in path:
            nwb.update_job_status(job_key, NwbExportStatusEnum(status))
        history = nwb.get_job_history(job_key)
        assert [entry["status_new"] for entry in history] == path


@pytest.mark.db
class TestNwbExportValidation:
    """The stored validation report."""

    @pytest.mark.parametrize("warnings", [0, 1])
    def test_store_validation_results(self, nwb, job_key, warnings):
        """A file can pass with or without warnings."""
        nwb.NwbExportValidation.insert1(
            {
                **job_key,
                "validation_timestamp": datetime.now(),
                "validation_passed": True,
                "validation_report_json": '{"messages": []}',
                "file_size_gb": 0.95,
                "nwb_inspector_passed": True,
                "hdf5_integrity_passed": True,
                "metadata_complete_passed": True,
                "validation_warnings_count": warnings,
                "validation_errors_count": 0,
            }
        )
        saved = (nwb.NwbExportValidation & job_key).fetch1()
        assert saved["validation_passed"] == 1
        assert saved["validation_report_json"] == '{"messages": []}'
        assert saved["validation_warnings_count"] == warnings


@pytest.mark.db
class TestNwbExportHandler:
    """The worker's queue pass."""

    @pytest.fixture
    def handler(self, nwb, monkeypatch):
        """The handler, seeing only this test's jobs and never posting to Slack."""
        from u19_pipeline.automatic_job import nwb_export_handler

        active = nwb.active_jobs
        monkeypatch.setattr(nwb, "active_jobs", lambda: active() & {"user_id": USER})
        monkeypatch.setattr(nwb_export_handler, "slack_utils", MagicMock())
        monkeypatch.setattr(nwb_export_handler.time, "sleep", lambda _: None)
        return nwb_export_handler.NwbExportHandler

    def test_queue_pass_moves_each_job_one_step(self, nwb, handler, monkeypatch):
        """Queued and checked jobs advance; one waiting for review does not."""
        ok = (True, {"error_message": None, "error_exception": None})
        for step in ("process_data_validation", "process_nwb_conversion"):
            monkeypatch.setattr(handler, step, lambda job: ok)
        jobs = [
            add_job(nwb, f"job_{i}", status_id=i, nwb_file_hash=HASH) for i in (0, 1, 3)
        ]
        handler.pipeline_handler_main()
        assert [int(nwb.get_job_status(job)[0]) for job in jobs] == [1, 2, 3]

    def test_pass_waits_for_a_live_worker_only(self, nwb, handler):
        """A reservation blocks while its connection is open, and not after."""
        table = nwb.NwbExportJob.table_name
        config = dj.config
        other = dj.Connection(
            config["database.host"],
            config["database.user"],
            config["database.password"],
            port=config["database.port"],
            use_tls=config["database.use_tls"],
        )
        # A worker on another machine, so only its database connection shows it lives.
        with patch.object(jobs_module.platform, "node", lambda: "other-host"):
            assert jobs_module.JobTable(other, nwb.schema.database).reserve(table, {})
        job = add_job(nwb, "bad", source_request={"version": 99})
        handler.pipeline_handler_main()
        assert nwb.get_job_status(job)[0] == NwbExportStatusEnum.QUEUED
        other.close()
        handler.pipeline_handler_main()
        assert nwb.get_job_status(job)[0] == NwbExportStatusEnum.FAILED
        assert not nwb.schema.jobs & {"table_name": table}

    @pytest.mark.parametrize(
        ("status", "uploads", "expected"),
        [
            (4, [], 3),
            (4, [("unknown", 0)], 3),  # chosen when submitted, before any review
            (5, [("unknown", 0)], 3),
            (5, [("unknown", 1)], 6),  # already sent by the first worker
            (3, [("unknown", 0)], 3),
        ],
    )
    def test_old_upload_choices_wait_for_review(
        self, nwb, handler, monkeypatch, status, uploads, expected
    ):
        """No job uploads because of a dandiset saved without a server (#289)."""
        upload = MagicMock()
        monkeypatch.setattr(handler, "process_upload", upload)
        job = add_job(nwb, status_id=status, nwb_file_hash=HASH)
        for server, done in uploads:
            row = {"dandi_instance": server, "upload_status": done}
            nwb.NwbExportJobDandi.insert1({**job, **row, "dandiset_id": "000111"})
        handler.pipeline_handler_main()
        handler.pipeline_handler_main()
        assert nwb.get_job_status(job)[0] == expected
        upload.assert_not_called()
        if status in (4, 5) and expected == 3:
            [entry] = nwb.get_job_history(job)
            assert "Review the file" in entry["error_message"]

    @pytest.mark.parametrize("server", ["sandbox", "unknown"])
    def test_a_recorded_upload_is_finished_after_a_crash(
        self, nwb, handler, monkeypatch, server
    ):
        """Issue #292: the worker died after recording the upload, before the status."""
        upload = MagicMock()
        monkeypatch.setattr(handler, "process_upload", upload)
        job = add_job(nwb, status_id=4)
        row = {"dandi_instance": server, "upload_status": 1, "dandiset_id": "000111"}
        nwb.NwbExportJobDandi.insert1({**job, **row})
        handler.pipeline_handler_main()
        handler.pipeline_handler_main()
        assert nwb.get_job_status(job)[0] == NwbExportStatusEnum.COMPLETED
        upload.assert_not_called()

    def test_an_upload_and_its_status_are_recorded_together(
        self, nwb, handler, monkeypatch
    ):
        """Issue #292: dying between the two writes must keep neither."""
        from u19_pipeline.automatic_job import nwb_export_handler
        from u19_pipeline.nwb_export.dandi import upload_client

        client = MagicMock()
        client.return_value.upload.return_value = "asset-id"
        monkeypatch.setattr(upload_client, "DandiUploadClient", client)
        monkeypatch.setattr(nwb, "get_dandi_api_key", lambda _user, _server: "key")
        monkeypatch.setattr(nwb_export_handler, "_find_old_output", lambda _: __file__)
        job = add_job(nwb, status_id=4, nwb_file_hash=HASH)
        row = {"dandi_instance": "sandbox", "dandiset_id": "000111"}
        nwb.NwbExportJobDandi.insert1({**job, **row, "upload_status": 0})
        with (
            patch.object(nwb.NwbExportLogStatus, "insert1", side_effect=SystemExit),
            pytest.raises(SystemExit),
        ):
            handler.pipeline_handler_main()
        uploads = nwb.NwbExportJobDandi & job
        assert uploads.fetch1("upload_status") == 0
        assert nwb.get_job_status(job)[0] == NwbExportStatusEnum.UPLOAD
        handler.pipeline_handler_main()
        assert uploads.fetch1("upload_status") == 1
        assert nwb.get_job_status(job)[0] == NwbExportStatusEnum.UPLOADED

    @pytest.mark.parametrize("status", [3, 4])
    def test_a_file_without_a_hash_is_checked_first(
        self, nwb, handler, monkeypatch, status
    ):
        """Issue #291: what an older worker checked cannot be told apart later."""
        from u19_pipeline.automatic_job.cronjob_nwb_export_enhanced import (
            NwbExportCronjob,
        )

        upload = MagicMock()

        def check(job):
            key = {"nwb_job_id": job["nwb_job_id"]}
            nwb.NwbExportJob.update1({**key, "nwb_file_hash": HASH})
            return True, {"error_message": None, "error_exception": None}

        monkeypatch.setattr(handler, "process_upload", upload)
        monkeypatch.setattr(handler, "process_validation", check)
        job = add_job(nwb, status_id=status)
        row = {"dandiset_id": "000111"}
        rows = [("sandbox", 0), ("production", 1), ("unknown", 0)]
        for server, done in rows:
            state = {"dandi_instance": server, "upload_status": done}
            nwb.NwbExportJobDandi.insert1({**job, **row, **state})
        NwbExportCronjob().run_until_idle()
        upload.assert_not_called()
        history = nwb.get_job_history(job)
        assert [entry["status_new"] for entry in history] == [2, 3]
        assert "checked again" in history[0]["error_message"]
        left = (nwb.NwbExportJobDandi & job).fetch("dandi_instance")
        assert sorted(left) == ["production", "unknown"]

    def test_an_old_job_gets_a_source_request(self, nwb, handler, monkeypatch):
        """The request is saved, so a rerun and the jobs page see the same inputs."""
        from u19_pipeline.automatic_job import nwb_export_handler as module

        calls = []

        def request_for_job(session, modalities, params):
            calls.append(
                (session["subject_fullname"], modalities[0]["numbers"], params)
            )
            return {"version": 3}

        monkeypatch.setattr(module, "request_for_job", request_for_job)
        params = "{'include_ephys': True, 'selected_ephys_jobs': [np.int64(5)]}"
        job = add_job(nwb, export_parameters=params)
        row = {"modality_name": "ephys", "modality_type": "processed"}
        nwb.NwbExportModality.insert1({**job, **row, "probe_numbers": "[np.int64(5)]"})
        module._adopt_old_job((nwb.NwbExportJob & job).fetch1())
        chosen = {"include_ephys": True, "selected_ephys_jobs": [5]}
        assert calls == [("test_mouse", [5], chosen)]
        saved = (nwb.NwbExportJob & job).fetch1()
        assert saved["source_request"] == {"version": 3}
        name = f"NWB/{nwb.schema.database}/{job['nwb_job_id']}.nwb"
        assert saved["output_filepath"].endswith(name)

    @pytest.mark.parametrize(
        ("params", "numbers", "message"),
        [
            ("{'include_ephys': True, 'selected", None, "parameters"),
            ("{'include_ephys': True}", "[5, 6", "numbers"),
        ],
    )
    def test_unreadable_old_choices_are_refused(
        self, nwb, handler, params, numbers, message
    ):
        """A choice that was cut off must not turn into another export."""
        from u19_pipeline.automatic_job import nwb_export_handler as module

        job = add_job(nwb, export_parameters=params)
        if numbers:
            row = {"modality_name": "ephys", "modality_type": "processed"}
            nwb.NwbExportModality.insert1({**job, **row, "probe_numbers": numbers})
        with pytest.raises(ValueError, match=f"{message} .* cannot be read"):
            module._adopt_old_job((nwb.NwbExportJob & job).fetch1())

    def test_jobs_that_name_their_inputs_are_left_alone(self, nwb, handler):
        from u19_pipeline.automatic_job import nwb_export_handler as module

        job = add_job(nwb, export_parameters="{'virmen_file': '/x.mat'}")
        module._adopt_old_job((nwb.NwbExportJob & job).fetch1())
        assert (nwb.NwbExportJob & job).fetch1("source_request") is None

    def test_until_idle_leaves_jobs_in_review(self, nwb, handler, monkeypatch):
        """The cron run takes a job through every worker stage, then stops."""
        from u19_pipeline.automatic_job.cronjob_nwb_export_enhanced import (
            NwbExportCronjob,
        )

        ok = (True, {"error_message": None, "error_exception": None})
        for step in ("data_validation", "nwb_conversion", "validation"):
            monkeypatch.setattr(handler, f"process_{step}", lambda job: ok)
        job = add_job(nwb, nwb_file_hash=HASH)
        NwbExportCronjob().run_until_idle()
        assert nwb.get_job_status(job)[0] == NwbExportStatusEnum.VALIDATION

    def test_data_validation_returns_tuple(self, handler):
        """A session without data is reported, not raised."""
        job = {
            "nwb_job_id": 999999999,
            "subject_fullname": "test_mouse",
            "session_date": "2026-02-24",
            "session_number": 1,
            "source_request": {"version": 99},
        }
        valid, error = handler.process_data_validation(job)
        assert not valid
        assert "output_filepath" in error["error_message"]


@pytest.mark.db
def test_a_crashed_inspector_is_not_recorded_as_passed(nwb, tmp_path, monkeypatch):
    """The report must not say NWB Inspector passed when it could not finish."""
    h5py = pytest.importorskip("h5py")
    nwbinspector = pytest.importorskip("nwbinspector")
    from u19_pipeline.automatic_job.nwb_export_handler import NwbExportHandler

    path = tmp_path / "file.nwb"
    with h5py.File(path, "w") as file:
        file["data"] = [1]

    def crash(**_kwargs):
        raise RuntimeError("inspector broke")

    monkeypatch.setattr(nwbinspector, "inspect_nwbfile", crash)
    monkeypatch.setenv("NWB_EXPORT_DATA_ROOT", str(tmp_path))
    key = add_job(nwb, output_filepath=str(path))
    NwbExportHandler.process_validation((nwb.NwbExportJob & key).fetch1())
    saved = (nwb.NwbExportJob & key).fetch1("nwb_file_hash")
    assert saved == hashlib.sha256(path.read_bytes()).hexdigest()
    report = (nwb.NwbExportValidation & key).fetch1()
    assert report["nwb_inspector_passed"] == 0
    assert "inspector broke" in report["validation_report_json"]

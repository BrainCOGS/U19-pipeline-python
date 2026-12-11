"""Tests for the pupil diameter computed from the DeepLabCut output of a pupillometry job.

``pupillometry_handler`` imports the ``acquisition`` and ``pupillometry`` schemas (which
need a database), ``params_config`` (which queries ``lab.SlackWebhooks`` at import time)
and ``clusters_paths_and_transfers`` (which needs ``element_interface`` and
``dj.config['custom']['root_data_dir']``). The module is imported once with those
dependencies stubbed, and ``sys.modules`` / ``dj.config`` are restored afterwards so no
stub leaks into other test modules.
"""

import pathlib
import sys
import types
from unittest import mock

import datajoint as dj
import numpy as np
import pandas as pd
import pytest

# Diameter of the circle with the same area as the ellipse of write_dlc_h5, per unit of r
DIAMETER_PER_R = 2 / np.sqrt(2)

BODYPARTS = [
    "upper_pupil",
    "upper_left_pupil",
    "left_pupil",
    "below_left_pupil",
    "below_pupil",
    "below_right_pupil",
    "right_pupil",
    "upper_right_pupil",
]


def _import_pupillometry_handler():
    element_interface = types.ModuleType("element_interface")
    element_interface_utils = types.ModuleType("element_interface.utils")
    element_interface_utils.__dict__["dict_to_uuid"] = lambda d: None
    stubs = {
        "element_interface": element_interface,
        "element_interface.utils": element_interface_utils,
        "u19_pipeline.lab": mock.MagicMock(),
        "u19_pipeline.acquisition": mock.MagicMock(),
        "u19_pipeline.pupillometry": mock.MagicMock(),
        "u19_pipeline.automatic_job.recording_handler": mock.MagicMock(),
    }
    saved_custom = dj.config.get("custom")
    dj.config["custom"] = {**(saved_custom or {}), "root_data_dir": "/tmp"}
    saved_modules = {name: sys.modules.get(name) for name in stubs}
    loaded_before = set(sys.modules)
    sys.modules.update(stubs)
    try:
        from u19_pipeline.automatic_job import pupillometry_handler

        return pupillometry_handler
    finally:
        dj.config["custom"] = saved_custom
        # Drop what was imported against the stubs (third party modules such as numpy
        # stay: they cannot be loaded twice in one process)
        for name in set(sys.modules) - loaded_before:
            if name.startswith("u19_pipeline."):
                del sys.modules[name]
        for name, module in saved_modules.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


ph = _import_pupillometry_handler()
Handler = ph.PupillometryProcessingHandler


def write_dlc_h5(path, radii):
    """DeepLabCut-like h5: per frame, the 8 pupil points on an ellipse with semi-axes r and
    r / 2, so the diameter of the circle with the same area is 2 * r / sqrt(2)."""
    angles = np.linspace(
        np.pi / 2, np.pi / 2 + 2 * np.pi, len(BODYPARTS), endpoint=False
    )
    columns = pd.MultiIndex.from_product(
        [["DLC_resnet50_test"], BODYPARTS, ["x", "y", "likelihood"]],
        names=["scorer", "bodyparts", "coords"],
    )
    rows = []
    for r in radii:
        row = []
        for a in angles:
            row += [300 + r * np.cos(a), 200 + r / 2 * np.sin(a), 1.0]
        rows.append(row)
    pd.DataFrame(rows, columns=columns).to_hdf(path, key="df_with_missing", mode="w")
    return str(path)


# getPupilDiameter still uses the EllipseModel API that scikit-image 0.26 deprecated
@pytest.mark.filterwarnings(
    "ignore::FutureWarning:u19_pipeline.automatic_job.pupillometry_handler"
)
class TestGetPupilDiameter:
    def test_returns_diameter_per_frame(self, tmp_path):
        radii = [10.0, 11.0, 12.0, 11.0, 10.0]
        h5 = write_dlc_h5(tmp_path / "video.h5", radii)

        diameter = Handler.getPupilDiameter(h5)

        assert isinstance(diameter, np.ndarray)
        assert diameter.dtype == float
        np.testing.assert_allclose(
            diameter, DIAMETER_PER_R * np.array(radii), rtol=1e-6
        )

    def test_outlier_frames_are_nan(self, tmp_path):
        # A blink or a lost track: one frame far from all the others
        radii = [10.0] * 30 + [60.0] + [10.0] * 30
        h5 = write_dlc_h5(tmp_path / "video.h5", radii)

        diameter = Handler.getPupilDiameter(h5)

        assert len(diameter) == len(radii)
        assert np.isnan(diameter[30])
        assert np.isnan(diameter).sum() == 1
        np.testing.assert_allclose(
            np.delete(diameter, 30), 10 * DIAMETER_PER_R, rtol=1e-6
        )

    def test_small_variations_are_not_outliers(self, tmp_path):
        radii = [10.0, 10.5, 11.0, 10.5, 10.0, 9.5, 9.0, 9.5]
        h5 = write_dlc_h5(tmp_path / "video.h5", radii)

        diameter = Handler.getPupilDiameter(h5)

        assert not np.isnan(diameter).any()
        np.testing.assert_allclose(
            diameter, DIAMETER_PER_R * np.array(radii), rtol=1e-6
        )

    def test_single_frame(self, tmp_path):
        h5 = write_dlc_h5(tmp_path / "video.h5", [10.0])

        diameter = Handler.getPupilDiameter(h5)

        np.testing.assert_allclose(diameter, [10 * DIAMETER_PER_R], rtol=1e-6)


def session(subject, date):
    return {
        "subject_fullname": subject,
        "session_date": date,
        "session_number": 0,
        "model_id": 1,
        "pupillometry_job_id": 1234,
        "remote_path_video_file": f"efonseca/{subject}/{date.replace('-', '')}_g0/"
        f"{subject}_{date.replace('-', '')}_g0.mj2",
    }


SESSION = session("efonseca_ef505_act133", "2026-03-12")


@pytest.fixture
def pipeline_env(tmp_path, monkeypatch):
    """Stub the DB, slurm and slack around the handler. Returns a function that
    takes the sessions the DB query returns, and gives (slack mock, update1 mock)."""
    processed = tmp_path / "processed"
    saved_custom = dj.config.get("custom")
    dj.config["custom"] = {
        **(saved_custom or {}),
        "pupillometry_root_data_dir": [str(tmp_path / "raw"), str(processed)],
    }
    update1 = mock.MagicMock()
    monkeypatch.setattr(
        ph.pupillometry,
        "PupillometrySessionModelData",
        mock.MagicMock(update1=update1),
        raising=False,
    )
    monkeypatch.setattr(ph.acquisition, "SessionVideo", mock.MagicMock(), raising=False)
    monkeypatch.setattr(
        ph.slurmlib,
        "check_slurm_job",
        lambda *a, **k: (ph.config.status_update_idx["NEXT_STATUS"], ""),
    )
    slack = mock.MagicMock()
    monkeypatch.setattr(
        ph.slack_utils, "send_slack_error_pupillometry_notification", slack
    )
    monkeypatch.setitem(
        ph.config.slack_webhooks_dict, "automation_pipeline_error_notification", "url"
    )

    class Env:
        def __call__(self, sessions):
            query = mock.MagicMock()
            # (SessionVideo * PupillometrySessionModelData & "...") [& restriction]
            query.fetch.return_value = [dict(x) for x in sessions]
            query.__and__.return_value = query
            ph.acquisition.SessionVideo.__mul__.return_value = query
            return slack, update1, query

        @staticmethod
        def output_dir(sess):
            d = processed / pathlib.Path(sess["remote_path_video_file"]).parent
            d.mkdir(parents=True, exist_ok=True)
            return d

    yield Env()
    dj.config["custom"] = saved_custom


def fail_with(exception):
    def fail(h5):
        raise exception

    return staticmethod(fail)


class TestCheckProcessedSessionsReportsError:
    def test_error_reports_the_exception(self, pipeline_env, monkeypatch):
        slack, update1, _ = pipeline_env([SESSION])
        (pipeline_env.output_dir(SESSION) / "video.h5").touch()
        monkeypatch.setattr(
            Handler,
            "getPupilDiameter",
            fail_with(
                AttributeError("'numpy.ndarray' object has no attribute 'rename'")
            ),
        )

        Handler.check_processed_pupillometry_sessions()

        slack.assert_called_once()
        error_info = slack.call_args.args[1]
        assert error_info["error_message"].startswith(
            "Could not get pupil diameter (check h5 or video file)"
        )
        assert (
            "AttributeError: 'numpy.ndarray' object has no attribute 'rename'"
            in error_info["error_message"]
        )
        assert error_info["error_exception"] is not None
        assert "Traceback (most recent call last)" in error_info["error_exception"]
        assert "in fail" in error_info["error_exception"]
        assert update1.call_args.args[0]["pupillometry_job_id"] == -1

    def test_long_errors_are_cropped(self, pipeline_env, monkeypatch):
        slack, _, _ = pipeline_env([SESSION])
        (pipeline_env.output_dir(SESSION) / "video.h5").touch()
        monkeypatch.setattr(
            Handler, "getPupilDiameter", fail_with(ValueError("x" * 5000))
        )

        Handler.check_processed_pupillometry_sessions()

        error_info = slack.call_args.args[1]
        assert len(error_info["error_message"]) <= 255
        assert len(error_info["error_exception"]) <= 1023

    def test_missing_h5_does_not_report_the_previous_stack(
        self, pipeline_env, monkeypatch
    ):
        no_h5 = session("efonseca_ef113_act113", "2024-06-08")
        slack, _, _ = pipeline_env([SESSION, no_h5])
        (pipeline_env.output_dir(SESSION) / "video.h5").touch()
        monkeypatch.setattr(Handler, "getPupilDiameter", fail_with(ValueError("boom")))

        Handler.check_processed_pupillometry_sessions()

        assert slack.call_count == 2
        missing = slack.call_args_list[1].args[1]
        assert (
            missing["error_message"]
            == "Didnt find any h5 files after deeplabcut analyze_video"
        )
        assert missing["error_exception"] is None


class TestRecoverFailedSessions:
    @pytest.fixture
    def sessions(self, pipeline_env):
        good = session("efonseca_ef505_act133", "2026-03-12")
        no_h5 = session("efonseca_ef113_act113", "2024-06-08")
        bad_h5 = session("efonseca_ef505_act133", "2026-01-17")
        for x in (good, no_h5, bad_h5):
            x["pupillometry_job_id"] = -1
        write_dlc_h5(pipeline_env.output_dir(good) / "video.h5", [10.0, 11.0, 12.0])
        (pipeline_env.output_dir(bad_h5) / "video.h5").write_text("not an h5 file")
        pipeline_env.output_dir(no_h5)
        return good, no_h5, bad_h5

    @staticmethod
    def key(sess):
        return {
            k: sess[k]
            for k in ("subject_fullname", "session_date", "session_number", "model_id")
        }

    @pytest.mark.filterwarnings(
        "ignore::FutureWarning:u19_pipeline.automatic_job.pupillometry_handler"
    )
    def test_dry_run_reports_and_stores_nothing(self, pipeline_env, sessions):
        good, no_h5, bad_h5 = sessions
        slack, update1, query = pipeline_env(sessions)

        result = Handler.recover_failed_pupillometry_sessions()

        update1.assert_not_called()
        slack.assert_not_called()
        assert result["recovered"] == [self.key(good)]
        assert result["no_h5"] == [self.key(no_h5)]
        assert [k for k, _ in result["failed"]] == [self.key(bad_h5)]
        assert "Could not get pupil diameter" in result["failed"][0][1]
        # Only sessions whose diameter failed after the job ran
        ph.acquisition.SessionVideo.__mul__.return_value.__and__.assert_any_call(
            "pupillometry_job_id = -1 and pupil_diameter is NULL"
        )

    @pytest.mark.filterwarnings(
        "ignore::FutureWarning:u19_pipeline.automatic_job.pupillometry_handler"
    )
    def test_commit_stores_the_diameter(self, pipeline_env, sessions):
        good, _, _ = sessions
        _, update1, _ = pipeline_env(sessions)

        Handler.recover_failed_pupillometry_sessions(commit=True)

        update1.assert_called_once()
        row = update1.call_args.args[0]
        assert {k: row[k] for k in self.key(good)} == self.key(good)
        np.testing.assert_allclose(
            row["pupil_diameter"],
            DIAMETER_PER_R * np.array([10.0, 11.0, 12.0]),
            rtol=1e-6,
        )
        assert "pupillometry_job_id" not in row

    def test_restriction_is_applied(self, pipeline_env):
        _, _, query = pipeline_env([])

        Handler.recover_failed_pupillometry_sessions(
            restriction={"subject_fullname": "efonseca_ef505_act133"}
        )

        query.__and__.assert_any_call({"subject_fullname": "efonseca_ef505_act133"})

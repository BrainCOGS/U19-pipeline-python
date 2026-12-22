"""
u19_pipeline.utils.imaging_behavior_sync re-exports the u19-alignment package.

The synchronization code and its tests live in packages/u19-alignment. These
tests check that the old import path still gives the same objects, and cover
the command line, which stays here because it loads the behavior log with scipy.
"""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace

import numpy as np
import pytest
import u19_alignment.i2c
import u19_alignment.imaging.clock
import u19_alignment.imaging.headers
import u19_alignment.imaging.labels

from u19_pipeline.utils import imaging_behavior_sync as ibs

REEXPORTED = {
    u19_alignment.i2c: [
        "I2C_DTYPE",
        "I2C_VALUES_PER_PACKET",
        "_RE_I2C",
        "_RE_I2C_PACKET",
        "decode_i2c_bytes",
        "find_i2c_packets",
    ],
    u19_alignment.imaging.headers: [
        "FileSyncInfo",
        "parse_scanimage_sync",
        "_RE_ACQ",
        "_RE_EPOCH",
        "_RE_FILE_ACQ",
        "_RE_FRAME_TS",
    ],
    u19_alignment.imaging.labels: [
        "MIN_BEHAVIOR_SECS",
        "split_vec",
        "sync_imaging_behavior",
        "_as_list",
        "trial_fully_imaged",
    ],
    u19_alignment.imaging.clock: [
        "behavior_times_by_page",
        "frame_times_on_behavior_clock",
    ],
}


@pytest.mark.parametrize(
    ("module", "name"),
    [(module, name) for module, names in REEXPORTED.items() for name in names],
    ids=lambda x: x if isinstance(x, str) else x.__name__,
)
def test_old_path_reexports_the_package_object(module, name):
    assert getattr(ibs, name) is getattr(module, name)


def test_old_rejection_constant_names():
    assert ibs._OUTLIER_MADS == u19_alignment.imaging.clock._REJECT_MADS
    assert ibs._OUTLIER_FLOOR_S == u19_alignment.imaging.clock._REJECT_FLOOR_SECONDS


def test_old_trial_fully_imaged_signature_takes_a_log_trial():
    trial = SimpleNamespace(time=np.arange(5) * 0.1)
    frame_time = np.arange(10) * 0.1
    sync_time = frame_time.copy()
    sync_iter = np.r_[0, 0, 1, 2, 3, 4, 5, 0, 0, 0]
    args = (np.arange(2, 7), frame_time, sync_time, sync_iter, np.ones(10, int), 0.1)
    assert ibs._trial_fully_imaged(trial, *args) is True
    sync_iter[:] = np.r_[3, 4, 5, 0, 0, 0, 0, 0, 0, 0]
    assert not ibs._trial_fully_imaged(trial, *(np.arange(0, 3), *args[1:]))


def test_old_private_decoder_name_still_works():
    np.testing.assert_array_equal(ibs._decode_i2c_bytes("1,0,1,0,83,2"), [1, 1, 595])


def test_old_private_decoder_name_keeps_its_lenient_decoding():
    """The old decoder took any whole number of uint16 values, as getSyncInfo does."""
    np.testing.assert_array_equal(
        ibs._decode_i2c_bytes("1,0,2,0,3,0,4,0"), [1, 2, 3, 4]
    )


DT = 0.02


def test_cli_reports_clock_fit_when_every_trial_is_partial(monkeypatch, capsys):
    trials = [
        SimpleNamespace(start=k * 50 * DT, time=np.arange(50) * DT) for k in range(5)
    ]
    log = SimpleNamespace(
        block=SimpleNamespace(trial=trials, start=[2026, 8, 7, 10, 0, 0])
    )
    # Frames 10..34 of trial 1: one frame per iteration, clocks equal.
    t = trials[0].start + trials[0].time[10:35]
    info = ibs.FileSyncInfo(
        movie_file="scan_00001_00001.tif",
        acquisition=1,
        epoch=datetime(2026, 8, 7, 10, 0, 0),  # noqa: DTZ001 - source and legacy fields are timezone-naive
        frame_time=t.copy(),
        sync_time=t.copy(),
        block=np.ones(t.size, dtype=np.int64),
        trial=np.ones(t.size, dtype=np.int64),
        iteration=np.arange(11, 36, dtype=np.int64),
    )
    # sync_imaging_behavior calls the name in u19_alignment.imaging.labels.
    monkeypatch.setattr(
        u19_alignment.imaging.labels, "parse_scanimage_sync", lambda _: info
    )
    monkeypatch.setattr(ibs, "load_behavior_log", lambda _: log)

    with pytest.warns(UserWarning) as warnings:
        ibs._main([info.movie_file, "--behavior-mat", "behavior.mat"])

    messages = [str(warning.message) for warning in warnings]
    assert any("trial 1 was only partly imaged" in message for message in messages)
    assert any("too few to fit the clocks" in message for message in messages)

    output = capsys.readouterr().out
    assert "frames with behavior info: 0" in output
    assert "behavior-clock fit: slope=1.000000000" in output

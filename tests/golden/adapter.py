"""The one place the golden tests call the Python imaging<->behavior sync.

The sync lives in the ``u19_alignment`` package (``packages/u19-alignment``); the DataJoint-facing
``u19_pipeline.utils.imaging_behavior_sync`` re-exports it and loads the behavior log. The tests take MATLAB's
argument and output conventions (1-based frames, the eight SyncImagingBehavior fields) and need no change when
the API moves: only this file does.
"""

from __future__ import annotations

import warnings
from datetime import datetime
from unittest import mock

import numpy as np
from u19_alignment.imaging import headers, labels

from u19_pipeline.utils import imaging_behavior_sync as ibs

FRAME_FIELDS = (
    "sync_im_frame",
    "sync_im_frame_global",
    "sync_behav_block_by_im_frame",
    "sync_behav_trial_by_im_frame",
    "sync_behav_iter_by_im_frame",
)
SPAN_FIELDS = (
    "sync_im_frame_span_by_behav_block",
    "sync_im_frame_span_by_behav_trial",
    "sync_im_frame_span_by_behav_iter",
)
FIELDS = FRAME_FIELDS + SPAN_FIELDS


def _fields(sync):
    out: dict[str, np.ndarray | list[np.ndarray]] = {
        f: np.asarray(sync[f], dtype=np.int64) for f in FRAME_FIELDS
    }
    for f in SPAN_FIELDS:
        out[f] = [np.asarray(s, dtype=np.int64).reshape(-1, 2) for s in sync[f]]
    return out


def python_sync(tiffs, log_path):
    """The eight SyncImagingBehavior fields as the Python sync computes them from TIFFs and a behavior .mat:
    per-frame int arrays and lists of (n, 2) int span arrays."""
    log = ibs.load_behavior_log(log_path)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sync = labels.sync_imaging_behavior([str(t) for t in tiffs], log)
    return _fields(sync)


def python_sync_frames(acquisitions, log):
    """The same from getSyncInfo-like per-frame vectors instead of TIFFs: ``acquisitions`` is a list of dicts
    with frame_time, sync_time, block, trial, iteration and acquisition (one file per acquisition, all with
    the same epoch); ``log`` a ``log`` struct as scipy loads it (``.block[i].trial[j].time``, ``.start``)."""
    epoch = datetime(2026, 1, 1)  # noqa: DTZ001 - source and legacy fields are timezone-naive
    files = {
        f"scan_{a['acquisition']:05d}_00001.tif": headers.FileSyncInfo(
            movie_file=f"scan_{a['acquisition']:05d}_00001.tif",
            acquisition=a["acquisition"],
            epoch=epoch,
            frame_time=np.asarray(a["frame_time"], dtype=float),
            sync_time=np.asarray(a["sync_time"], dtype=float),
            block=np.asarray(a["block"], dtype=np.int64),
            trial=np.asarray(a["trial"], dtype=np.int64),
            iteration=np.asarray(a["iteration"], dtype=np.int64),
        )
        for a in acquisitions
    }
    # sync_imaging_behavior reads the TIFFs through the name in u19_alignment.imaging.labels
    with (
        mock.patch.object(labels, "parse_scanimage_sync", files.__getitem__),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("ignore")
        sync = labels.sync_imaging_behavior(list(files), log)
    return _fields(sync)


def python_header(tiff):
    """getSyncInfo's outputs for one TIFF: acquisition, epoch (6 numbers), frame and packet times, data (3, n)."""
    info = headers.parse_scanimage_sync(tiff)
    e = info.epoch
    epoch = [e.year, e.month, e.day, e.hour, e.minute, e.second + e.microsecond / 1e6]
    data = np.vstack([info.block, info.trial, info.iteration])
    return info.acquisition, np.array(epoch), info.frame_time, info.sync_time, data


def python_trial_fully_imaged(
    iter_time, frames, frame_time, sync_time, sync_iter, frame_acq, frame_period
):
    """trialFullyImaged with MATLAB's arguments (``frames`` 1-based)."""
    return bool(
        labels.trial_fully_imaged(
            np.asarray(iter_time, dtype=float),
            np.asarray(frames, dtype=np.int64) - 1,
            np.asarray(frame_time, dtype=float),
            np.asarray(sync_time, dtype=float),
            np.asarray(sync_iter, dtype=np.int64),
            float(frame_period),
            np.asarray(frame_acq, dtype=np.int64),
        )
    )

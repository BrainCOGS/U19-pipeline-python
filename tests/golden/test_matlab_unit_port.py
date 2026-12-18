"""U19-pipeline-matlab's partial-trial unit tests, ported to the Python sync.

The 9 cases of tests/TestTrialFullyImaged.m (trialFullyImaged alone) and the 5 of
tests/TestPartialTrialLabels.m (the label and span code), from PR #72 (7bbc7d3). Same synthetic session: 5
back-to-back trials of 50 iterations, one frame per iteration, equal clocks, so frame k carries the packet of
iteration k; 30 frames without packets before and after unless a case says otherwise. Indices in the comments
are MATLAB's (1-based, inclusive). TestPartialTrialLabels runs only the code after the block-index check, so
its expectations hold for the Python sync as a whole.
"""

from __future__ import annotations

from types import SimpleNamespace

import numpy as np

from .adapter import python_sync_frames, python_trial_fully_imaged
from .cases import tfi_session

DT, NITER, NTRIALS = 0.02, 50, 5


def keep(s, idx):
    return {k: (v if k == "iterTime" else v[idx]) for k, v in s.items()}


def judge(s):
    """trialFullyImaged for every trial that has frames, False otherwise."""
    period = np.median(np.diff(s["frameTime"]))
    imaged = [False] * NTRIALS
    for t in range(1, NTRIALS + 1):
        frames = np.flatnonzero(s["trial"] == t) + 1
        if frames.size:
            imaged[t - 1] = python_trial_fully_imaged(
                s["iterTime"],
                frames,
                s["frameTime"],
                s["syncTime"],
                s["iter"],
                s["acq"],
                period,
            )
    return imaged


# ---- TestTrialFullyImaged ------------------------------------------------------------------------------------


def test_whole_session_keeps_every_trial():
    assert judge(tfi_session(30, 30)) == [True] * 5


def test_imaging_stopped_mid_trial_drops_that_trial():
    # The reported case: imaging ended 10 iterations into trial 3 (keep 1:30+2*50+10).
    s = keep(tfi_session(30, 0), np.arange(30 + 2 * 50 + 10))
    assert judge(s) == [True, True, False, False, False]


def test_imaging_started_mid_trial_drops_that_trial():
    s = tfi_session(0, 30)
    s = keep(s, np.arange(20, s["trial"].size))  # 21:end
    assert judge(s) == [False, True, True, True, True]


def test_imaging_stopped_on_a_trial_boundary_keeps_the_trial():
    s = keep(tfi_session(30, 0), np.arange(30 + 2 * 50))
    assert judge(s) == [True, True, False, False, False]


def test_one_missing_frame_is_tolerated():
    s = keep(tfi_session(30, 0), np.arange(30 + 2 * 50 - 1))
    assert judge(s)[:2] == [True, True]


def test_late_packets_do_not_drop_a_trial():
    # End-of-trial packets reach ScanImage 200-450 ms late.
    s = tfi_session(30, 30)
    s["syncTime"] = np.where(s["iter"] == 50, s["syncTime"] + 0.4, s["syncTime"])
    assert judge(s) == [True] * 5


def test_single_imaged_frame_is_dropped():
    s = keep(tfi_session(30, 0), np.arange(30 + 50 + 1))
    assert judge(s) == [True, False, False, False, False]


def test_trial_straddling_two_acquisitions_is_dropped():
    # Imaging was stopped and restarted during trial 3: acq(171:end) = 2, keep [1:140, 171:end].
    s = tfi_session(30, 30)
    s["acq"][170:] = 2
    s = keep(s, np.r_[0:140, 170 : s["trial"].size])
    assert judge(s) == [True, True, False, True, True]


def test_trial_without_iteration_times_is_kept():
    s = keep(tfi_session(30, 0), np.arange(30 + 2 * 50 + 10))
    frames = np.flatnonzero(s["trial"] == 3) + 1
    assert python_trial_fully_imaged(
        [], frames, s["frameTime"], s["syncTime"], s["iter"], s["acq"], DT
    )


# ---- TestPartialTrialLabels ----------------------------------------------------------------------------------


def run_sync(s):
    log = SimpleNamespace(
        block=SimpleNamespace(
            start=[2026, 1, 1, 0, 0, 0],
            trial=[
                SimpleNamespace(start=0.0, time=s["iterTime"]) for _ in range(NTRIALS)
            ],
        )
    )
    acquisitions = []
    for a in np.unique(s["acq"]):
        m = s["acq"] == a
        acquisitions.append(
            {
                "acquisition": int(a),
                "frame_time": s["frameTime"][m],
                "sync_time": s["syncTime"][m],
                "block": (s["trial"][m] > 0).astype(int),
                "trial": s["trial"][m].astype(int),
                "iteration": s["iter"][m].astype(int),
            }
        )
    return python_sync_frames(acquisitions, log)


def verify_excluded(s, dropped):
    key = run_sync(s)
    rejected = np.isin(s["trial"], dropped)
    block = np.where(rejected, 0, (s["trial"] > 0).astype(int))
    np.testing.assert_array_equal(key["sync_behav_block_by_im_frame"], block)
    np.testing.assert_array_equal(
        key["sync_behav_trial_by_im_frame"], np.where(rejected, 0, s["trial"])
    )
    np.testing.assert_array_equal(
        key["sync_behav_iter_by_im_frame"], np.where(rejected, 0, s["iter"])
    )
    for t in dropped:
        assert key["sync_im_frame_span_by_behav_trial"][t - 1].size == 0
        assert key["sync_im_frame_span_by_behav_iter"][t - 1].size == 0
    retained = np.flatnonzero(block > 0) + 1
    span = key["sync_im_frame_span_by_behav_block"][0]
    if retained.size:
        np.testing.assert_array_equal(span.ravel(), retained[[0, -1]])
    else:
        assert span.size == 0


def test_partial_labels_stop_mid_trial():
    verify_excluded(keep(tfi_session(30, 30), np.arange(140)), [3])


def test_partial_labels_start_mid_trial():
    s = tfi_session(30, 30)
    verify_excluded(keep(s, np.arange(50, s["trial"].size)), [1])


def test_partial_labels_restart_mid_trial():
    s = tfi_session(30, 30)
    s["acq"][170:] = 2
    verify_excluded(keep(s, np.r_[0:140, 170 : s["trial"].size]), [3])


def test_partial_labels_only_partial_trial():
    verify_excluded(keep(tfi_session(30, 30), np.arange(50, 60)), [1])


def test_partial_labels_complete_trials_unchanged():
    verify_excluded(tfi_session(30, 30), [])

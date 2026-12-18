"""Imaging-clock -> behavior-clock fit from the frames' I2C packets."""

import numpy as np

from u19_alignment._util import _as_list
from u19_alignment.imaging.headers import FileSyncInfo


def behavior_times_by_page(sync, log):
    """Behavior-clock time of each page's I2C packet, NaN where there is none.

    A page gets a time when its packet names a (block, trial, iteration) that
    exists in the behavior log: ``trial.start + trial.time[iteration - 1]``.
    Original packet labels are used even when partial trials have no frame span.
    Pages without a packet or with indices missing from the log get NaN.
    """
    blocks = _as_list(log.block)
    files = sync["files"]
    sync_time = np.concatenate([f.sync_time for f in files])
    if all(isinstance(f, FileSyncInfo) for f in files):
        block = np.concatenate([f.block for f in files])
        trial = np.concatenate([f.trial for f in files])
        iteration = np.concatenate([f.iteration for f in files])
    else:
        # Support sync dictionaries whose files contain only timing metadata.
        block = sync["sync_behav_block_by_im_frame"]
        trial = sync["sync_behav_trial_by_im_frame"]
        iteration = sync["sync_behav_iter_by_im_frame"]
    behav_t = np.full(sync_time.size, np.nan)
    for i in np.flatnonzero(~np.isnan(sync_time)):
        blk, tri, itr = int(block[i]), int(trial[i]), int(iteration[i])
        if blk < 1 or tri < 1 or itr < 1 or blk > len(blocks):
            continue
        trials = _as_list(blocks[blk - 1].trial)
        if tri > len(trials):
            continue
        t = np.atleast_1d(trials[tri - 1].time)
        if itr <= t.size:
            behav_t[i] = trials[tri - 1].start + t[itr - 1]
    return behav_t


def behavior_page_window(sync, log):
    """First and last page (0-based, inclusive) recorded during behavior.

    Found by time on the fitted clock: the page in which the first logged
    iteration falls, through the page in which the last one falls. Packet
    arrival is not used to bound it -- a trial's first packet is sent after
    trial setup and routinely arrives a frame or more late, which would drop
    the frames in which behavior began. Pages outside cannot be tied to any
    part of the experiment; pages inside without a packet (stalls at trial
    ends) stay inside. Trials missing from the log (an aborted final trial)
    are not behavior. If imaging started after behavior, the window starts at
    page 0 (likewise at the end).
    """
    page_t, *_ = frame_times_on_behavior_clock(sync, log)
    starts, ends = [], []
    for blk in _as_list(log.block):
        for trial in _as_list(blk.trial):
            t = np.atleast_1d(trial.time)
            if t.size and np.isfinite(trial.start):
                starts.append(trial.start + t[0])
                ends.append(trial.start + t[-1])
    if not starts:
        raise ValueError("The behavior log contains no iterations.")
    # page p covers [page_t[p], page_t[p + 1]); the 1 us tolerance keeps an
    # iteration that lands exactly on a page start (up to fit round-off) in
    # that page rather than the one before
    tol = 1e-6
    first = int(np.searchsorted(page_t, min(starts) + tol, side="right")) - 1
    last = int(np.searchsorted(page_t, max(ends) + tol, side="right")) - 1
    first, last = max(first, 0), min(last, page_t.size - 1)
    if last < 0 or first > page_t.size - 1 or last < first:
        raise ValueError("The behavior log does not overlap the imaging.")
    return first, last


def frame_times_on_behavior_clock(sync, log):
    """Per-frame timestamps on the ViRMEn behavior clock, for NWB alignment.

    For every imaging frame with sync info, the behavior time of its
    (block, trial, iteration) is ``trial.start + trial.time[iteration - 1]``
    (seconds since ViRMEn session start).  A least-squares linear fit of
    behavior time against the imaging frame clock then yields timestamps for
    *all* frames — including the leading/trailing stretches without I2C
    packets — expressed on the behavior clock.

    Returns (timestamps, slope, offset, residual_std).
    """
    frame_time = np.concatenate([f.frame_time for f in sync["files"]])
    sync_time = np.concatenate([f.sync_time for f in sync["files"]])
    behav_t = behavior_times_by_page(sync, log)

    valid = ~np.isnan(behav_t)
    if valid.sum() < 2:
        raise ValueError("Not enough synchronized frames to fit a clock mapping.")
    # the I2C packet timestamp marks when the iteration happened on the
    # imaging clock; frames between packets interpolate linearly
    slope, offset, residual = _robust_linear_fit(sync_time[valid], behav_t[valid])
    return slope * frame_time + offset, slope, offset, residual


# Packets further than this from the fit are candidates for rejection even
# when the scatter of good packets is tiny; well above the ~1 ms scatter of
# good packets, well below the 200-450 ms lateness of end-of-trial packets.
_OUTLIER_FLOOR_S = 0.005
_OUTLIER_MADS = 5.0


def _robust_linear_fit(x, y, max_passes=5):
    """Least-squares line with iterative rejection of late packets.

    Once per trial, ViRMEn does its end-of-trial work (``logEnd``,
    ``endVRTrial``, the performance-plot update) after ``vr.timeElapsed`` has
    been stamped for that iteration and before ``updateDAQSyncSignals`` sends
    the packet. That one packet reaches ScanImage 200-450 ms after the time the
    behavior log records for it. A plain fit lets those outliers drag the
    slope and inflate the residual; here they are dropped by a MAD-based
    threshold and the line is refit on the rest.

    Returns ``(slope, offset, residual_std)`` where the residual is the scatter
    of the packets kept. Never rejects down to fewer than two points.
    """
    keep = np.ones(x.size, dtype=bool)
    slope, offset = np.polyfit(x, y, 1)
    for _ in range(max_passes):
        resid = y - (slope * x + offset)
        centre = np.median(resid[keep])
        mad = 1.4826 * np.median(np.abs(resid[keep] - centre))
        new_keep = np.abs(resid - centre) <= max(_OUTLIER_MADS * mad, _OUTLIER_FLOOR_S)
        if new_keep.sum() < 2 or np.array_equal(new_keep, keep):
            break
        keep = new_keep
        slope, offset = np.polyfit(x[keep], y[keep], 1)
    resid = y[keep] - (slope * x[keep] + offset)
    return slope, offset, float(np.std(resid))

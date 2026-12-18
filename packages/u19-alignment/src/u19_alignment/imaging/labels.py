"""Per-frame behavior labels and frame spans for imaging.

Port of ``imaging_pipeline.SyncImagingBehavior.makeTuples``
(U19-pipeline-matlab/schemas/+imaging_pipeline/SyncImagingBehavior.m):
stitches the per-file sync streams together, forward-fills frames that
received no I2C packet, sanity-checks against the behavior log and builds
the per-frame block/trial/iteration vectors and the frame-span tables
stored in ``u19_imaging_pipeline.SyncImagingBehavior``
-> :func:`sync_imaging_behavior`.

Output field names and index conventions (1-based frame indices, and the
iteration-span offset quirk) intentionally match the MATLAB code so results
are directly comparable with existing database entries.
"""

import warnings
from datetime import datetime

import numpy as np

from u19_alignment._util import _as_list
from u19_alignment.imaging.headers import _RE_FILE_ACQ, parse_scanimage_sync

# for assuming that frames with no sync data are actually within some
# abnormally long behavioral iteration (cfg.minBehaviorSecs in MATLAB)
MIN_BEHAVIOR_SECS = 2.0


def split_vec(x):
    """Runs of equal consecutive values, like SplitVec(x,'equal','firstval','bracket').

    Returns (first_values, brackets) where brackets is (n_runs, 2) with
    0-based [first, last] index of each run.
    """
    x = np.asarray(x)
    if x.size == 0:
        return np.array([]), np.zeros((0, 2), dtype=np.int64)
    change = np.flatnonzero(np.diff(x) != 0)
    first = np.concatenate(([0], change + 1))
    last = np.concatenate((change, [x.size - 1]))
    return x[first], np.column_stack((first, last))


def _trial_fully_imaged(
    trial, frames, frame_time, sync_time, sync_iter, frame_acq, frame_period
):
    """Whether one acquisition's frames cover the whole of a behavior trial.

    ``frames`` are the (0-based) frames labelled with the trial. Its packets,
    matched to the logged iteration times, place the trial on the imaging
    clock; the median offset ignores the late first and end-of-trial packets.
    The trial counts as imaged if the acquisition its packets fall in ran from
    its first to its last iteration, give or take one frame. A trial whose
    log has no iteration times cannot be judged and counts as imaged.
    """
    t = np.atleast_1d(np.asarray(trial.time, dtype=float))
    itr = sync_iter[frames]
    has = ~np.isnan(sync_time[frames]) & (itr >= 1) & (itr <= t.size)
    if not has.any():
        return t.size == 0
    offset = np.median(sync_time[frames][has] - t[itr[has] - 1])
    acqs = np.unique(frame_acq[frames[has]])
    if acqs.size > 1:
        return False
    acq_time = frame_time[frame_acq == acqs[0]]
    return (
        acq_time[0] - frame_period <= offset + t[0]
        and offset + t[-1] <= acq_time[-1] + frame_period
    )


def sync_imaging_behavior(tif_files, log=None, min_behavior_secs=MIN_BEHAVIOR_SECS):
    """Synchronize a sequence of ScanImage TIFFs with a ViRMEn behavior log.

    Port of imaging_pipeline.SyncImagingBehavior.makeTuples.

    Parameters
    ----------
    tif_files : sequence of str/Path, in acquisition order (file_number order)
    log : the ``log`` struct from the behavior .mat file (see
        :func:`load_behavior_log`), or None to skip the behavior-based
        consistency checks (per-frame vectors and spans are still produced).

    Returns
    -------
    dict with the same fields (and 1-based index conventions) as the
    ``u19_imaging_pipeline.SyncImagingBehavior`` DataJoint table, plus
    ``files``: the list of :class:`FileSyncInfo` used.
    """
    blocks = _as_list(log.block) if log is not None else None

    files = []
    sync_frame, sync_global = [], []
    ref_epoch = None
    current_acquis, total_frames = 0, 0

    for i_file, tif_file in enumerate(tif_files):
        info = parse_scanimage_sync(tif_file)

        if i_file == 0 and np.all(np.isnan(info.sync_time)):
            warnings.warn("Sync data was not found", stacklevel=2)
            return None

        # trust the acquisition number embedded in the file name over the header
        m = _RE_FILE_ACQ.search(str(tif_file))
        if m:
            file_acquis = int(m.group(1))
            if file_acquis != info.acquisition:
                warnings.warn(
                    f"Acquisition number according to file name ({file_acquis}) "
                    f"not equal to that stored ({info.acquisition}) in file {tif_file}.",
                    stacklevel=2,
                )
                info.acquisition = file_acquis

        # express all times relative to the first file's epoch
        if i_file == 0:
            ref_epoch = info.epoch
        else:
            offset = (info.epoch - ref_epoch).total_seconds()
            info.frame_time = info.frame_time + offset
            info.sync_time = info.sync_time + offset

        info.clock_time = np.datetime64(info.epoch, "ms") + np.round(
            info.frame_time
        ).astype("timedelta64[s]")

        if info.acquisition > current_acquis:
            current_acquis = info.acquisition
            total_frames = 0
        elif info.acquisition < current_acquis:
            raise ValueError(
                "Encountered decreasing acquisition number while "
                "processing supposedly sorted files."
            )

        frames = np.arange(1, info.num_frames + 1)
        sync_frame.append(frames)
        sync_global.append(total_frames + frames)
        total_frames += info.num_frames

        files.append(info)

    sync_frame = np.concatenate(sync_frame)
    sync_global = np.concatenate(sync_global)
    frame_time = np.concatenate([f.frame_time for f in files])
    sync_time = np.concatenate([f.sync_time for f in files])
    sync_block = np.concatenate([f.block for f in files])
    sync_trial = np.concatenate([f.trial for f in files])
    sync_iter = np.concatenate([f.iteration for f in files])
    frame_acq = np.concatenate([np.full(f.num_frames, f.acquisition) for f in files])

    if np.any(np.diff(frame_time) <= 0):
        raise ValueError(
            "Frame times are not in strictly ascending order. "
            "Are the file timestamps correct?"
        )

    # ---- Patch frames with no sync info (forward-fill), omitting the
    # ambiguous no-data stretches at the very beginning and end of the session
    no_sync_val, brackets = split_vec(np.isnan(sync_time).astype(int))
    interior = (
        (no_sync_val == 1)
        & (brackets[:, 0] > 0)
        & (brackets[:, 1] < frame_time.size - 1)
    )
    i1, i2 = brackets[interior, 0], brackets[interior, 1]

    delta_time = frame_time[i2 + 1] - frame_time[i1]
    poor = delta_time > min_behavior_secs
    if np.any(poor):
        warnings.warn(
            f"long lags encountered between synching timestamps: {delta_time[poor]}",
            stacklevel=2,
        )

    for a, b in zip(i1, i2, strict=True):
        # A packet-less start of a new acquisition cannot inherit an old trial.
        end = min(b + 1, np.searchsorted(frame_acq, frame_acq[a - 1], side="right"))
        sync_block[a:end] = sync_block[a - 1]
        sync_trial[a:end] = sync_trial[a - 1]
        sync_iter[a:end] = sync_iter[a - 1]

    if np.any((sync_block == 0) != (sync_trial == 0)):
        raise ValueError("Incompatible presence of block/trial synchronization info.")

    # ---- HACK (from MATLAB): forcibly terminated trials appear in the sync
    # stream but not in the behavior log; erase them
    if blocks is not None:
        img_block, blk_brackets = split_vec(sync_block)
        for j_block, (a, b) in zip(img_block, blk_brackets, strict=True):
            if j_block < 1:
                continue
            n_trials = np.size(blocks[j_block - 1].trial)
            max_trial = sync_trial[a : b + 1].max()
            if max_trial == n_trials + 1:
                warnings.warn(
                    f"Nonexistent trial {max_trial} recorded in imaging data for "
                    f"behavioral block {j_block} ({n_trials} trials); "
                    "will assume that it was aborted.",
                    stacklevel=2,
                )
                erase = np.flatnonzero(sync_trial[a : b + 1] == max_trial) + a
                sync_block[erase] = 0
                sync_trial[erase] = 0
                sync_iter[erase] = 0
            elif max_trial > n_trials:
                raise ValueError(
                    f"Trial {max_trial} recorded in imaging data for behavioral "
                    f"block {j_block} which only has {n_trials} trials."
                )

        # ---- Wall-clock sanity check: behavior block start times should line
        # up (in order) with the imaging wall-clock time of each block's first
        # frame.  (The MATLAB code additionally re-derives block indices with a
        # tolerance-based binary search to absorb clock drift between the two
        # computers; content-based matching makes that redundant here, so we
        # only verify ordering.)
        img_block, blk_brackets = split_vec(sync_block)
        has_img = img_block > 0
        if np.any(has_img):
            img_first_time = frame_time[blk_brackets[has_img, 0]]
            if np.any(np.diff(img_first_time) <= 0):
                raise ValueError(
                    "Expected blocks recorded during imaging to be non-decreasing."
                )
            block_starts = []
            for blk in blocks:
                y, mo, d, h, mi, s = np.asarray(blk.start, dtype=float)
                block_starts.append(
                    datetime(
                        int(y),
                        int(mo),
                        int(d),
                        int(h),
                        int(mi),
                        int(s),
                        int(round((s % 1) * 1e6)),
                    )
                )
            if sorted(block_starts) != block_starts:
                raise ValueError("Behavioral block start times are not sorted.")

    # ---- Spans: first/last frame (1-based, over the concatenated frame axis)
    # for each behavior block, trial and iteration
    img_block, blk_brackets = split_vec(sync_block)
    frame_period = np.median(np.diff(frame_time)) if frame_time.size > 1 else 0.0

    n_blocks = len(blocks) if blocks is not None else int(sync_block.max())
    span_by_block = [np.zeros((0, 2), dtype=np.int64)] * n_blocks
    span_by_trial = []
    span_by_iter = []

    for i_block in range(1, n_blocks + 1):
        run = np.flatnonzero(img_block == i_block)
        if run.size == 0:
            continue
        a, b = blk_brackets[run[0], 0], blk_brackets[run[-1], 1]

        # One block may resume after packet-less frames at an acquisition restart.
        block_trials = np.where(
            sync_block[a : b + 1] == i_block, sync_trial[a : b + 1], 0
        )
        trial_vals, trial_brackets = split_vec(block_trials)
        trial_brackets = trial_brackets + a  # absolute 0-based
        n_trials = (
            np.size(blocks[i_block - 1].trial)
            if blocks is not None
            else int(trial_vals.max())
        )
        trial_span = [np.zeros((0, 2), dtype=np.int64)] * n_trials
        for t_val, (ta, tb) in zip(trial_vals, trial_brackets, strict=True):
            if t_val > 0:
                previous = trial_span[t_val - 1]
                first = previous[0] if previous.size else ta + 1
                trial_span[t_val - 1] = np.array([first, tb + 1])  # 1-based

        # trials that imaging only partly covered (it started or stopped
        # during them, or they fall in a gap between acquisitions) get no span,
        # like trials that were not imaged at all
        if blocks is not None:
            trials = _as_list(blocks[i_block - 1].trial)
            for i_trial, tspan in enumerate(trial_span):
                if tspan.size and not _trial_fully_imaged(
                    trials[i_trial],
                    np.arange(tspan[0] - 1, tspan[1]),
                    frame_time,
                    sync_time,
                    sync_iter,
                    frame_acq,
                    frame_period,
                ):
                    warnings.warn(
                        f"Block {i_block} trial {i_trial + 1} was only "
                        "partly imaged; it gets no frame span.",
                        stacklevel=2,
                    )
                    erase = (sync_block == i_block) & (sync_trial == i_trial + 1)
                    sync_block[erase] = 0
                    sync_trial[erase] = 0
                    sync_iter[erase] = 0
                    trial_span[i_trial] = np.zeros((0, 2), dtype=np.int64)

        # Block spans cover only frames retained for behavioral analysis.
        retained = np.flatnonzero(sync_block == i_block)
        span_by_block[i_block - 1] = (
            retained[[0, -1]] + 1 if retained.size else np.zeros((0, 2), dtype=np.int64)
        )

        for i_trial in range(n_trials):
            tspan = trial_span[i_trial]
            if tspan.size == 0:
                span_by_iter.append(np.zeros((0, 2), dtype=np.int64))
                continue
            ta, tb = tspan[0] - 1, tspan[1] - 1  # back to 0-based
            iter_vals, iter_brackets = split_vec(sync_iter[ta : tb + 1])
            n_iter = int(iter_vals.max())
            iteration = np.zeros((n_iter, 2), dtype=np.int64)
            sel = iter_vals > 0
            iteration[iter_vals[sel] - 1] = iter_brackets[sel] + 1  # 1-based, rel.

            # iterations without info fall in the same frame as the previous one
            no_info, nb = split_vec((iteration[:, 0] < 1).astype(int))
            for v, (na, nbend) in zip(no_info, nb, strict=True):
                if v == 1 and na > 0:
                    iteration[na : nbend + 1] = iteration[na - 1]

            # NOTE: MATLAB stores iteration spans as (run index within the
            # trial) + (trial span start), i.e. one greater than the absolute
            # 1-based frame index used by the trial/block spans.  Kept as-is
            # for compatibility with existing database entries.
            span_by_iter.append(iteration + tspan[0])

        span_by_trial.extend(trial_span)

    return {
        "sync_im_frame": sync_frame,
        "sync_im_frame_global": sync_global,
        "sync_behav_block_by_im_frame": sync_block,
        "sync_behav_trial_by_im_frame": sync_trial,
        "sync_behav_iter_by_im_frame": sync_iter,
        "sync_im_frame_span_by_behav_block": span_by_block,
        "sync_im_frame_span_by_behav_trial": span_by_trial,
        "sync_im_frame_span_by_behav_iter": span_by_iter,
        "files": files,
    }

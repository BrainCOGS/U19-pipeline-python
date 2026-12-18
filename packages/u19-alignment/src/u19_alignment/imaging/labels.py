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
from dataclasses import dataclass
from datetime import datetime

import numpy as np

from u19_alignment._util import _as_list
from u19_alignment.behavior import IterationClock
from u19_alignment.imaging.clock import AlignmentError
from u19_alignment.imaging.headers import (
    _RE_FILE_ACQ,
    parse_scanimage_sync,
    stitched_packets,
)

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


def trial_fully_imaged(
    iteration_times,
    frames,
    frame_times,
    packet_times,
    packet_iterations,
    frame_period,
    frame_acquisition=None,
):
    """Whether one acquisition ran from a trial's first logged iteration to its last, give or take one frame.

    Port of ``trialFullyImaged.m`` (U19-pipeline-matlab#72). ``frames`` are
    the (0-based) frames of the trial's span; ``packet_times`` and
    ``packet_iterations`` are per frame, from its first packet (NaN time where
    none). The median packet-minus-iteration offset places the trial on the
    imaging clock, so the late first and end-of-trial packets don't move it.

    ``frame_acquisition`` gives each frame's acquisition; as in MATLAB, a span
    whose frames (all of them, with or without a packet) come from more than
    one acquisition is not fully imaged. Without it, all frames are one
    acquisition. A trial whose log has no iteration times can't be judged and
    counts as imaged.
    """
    iteration_times = np.asarray(iteration_times, dtype="float64").ravel()
    frames = np.asarray(frames, dtype=int)
    times, iterations = packet_times[frames], packet_iterations[frames]
    has = ~np.isnan(times) & (iterations >= 1) & (iterations <= iteration_times.size)
    if not has.any():
        return iteration_times.size == 0
    offset = np.median(times[has] - iteration_times[iterations[has] - 1])
    if frame_acquisition is None:
        acquisition_times = frame_times
    else:
        acquisitions = np.unique(frame_acquisition[frames])
        if acquisitions.size > 1:
            return False
        acquisition_times = frame_times[frame_acquisition == acquisitions[0]]
    return bool(
        acquisition_times[0] - frame_period <= offset + iteration_times[0]
        and offset + iteration_times[-1] <= acquisition_times[-1] + frame_period
    )


def _trial_fully_imaged(
    trial, frames, frame_time, sync_time, sync_iter, frame_acq, frame_period
):
    """:func:`trial_fully_imaged` for a log ``trial`` struct (the old signature)."""
    return trial_fully_imaged(
        trial.time, frames, frame_time, sync_time, sync_iter, frame_period, frame_acq
    )


@dataclass(frozen=True)
class FramePackets:
    """Frames and packets for :func:`frame_labels`.

    ``frames`` is a table (dict of per-frame arrays) with ``frame_number`` or
    ``timestamp``, plus ``timestamp`` when labelling with a clock and
    optionally ``acquisition_number``. ``packets`` is a table with
    ``frame_index`` (0-based), ``timestamp``, ``block``, ``trial`` and
    ``iteration``, in header order. The NWB converter's ``Acquisition`` has
    the same two attributes.
    """

    frames: dict
    packets: dict


def frame_labels(acquisition, trials_per_block, clock=None):
    """Per frame, the behavior block, trial and iteration as SyncImagingBehavior stores them (0 = none).

    ``acquisition`` has ``frames`` and ``packets`` tables (see
    :class:`FramePackets`). This follows the canonical MATLAB:

    * each frame takes its first packet's labels;
    * interior frames with no packet repeat the last frame that had one,
      but never across an acquisition boundary (frames' ``acquisition_number``);
      frames before the first and after the last packet stay 0;
    * in each contiguous run of a block, frames of the trial after the block's
      last logged one (the trial running when ViRMEn stopped) are cleared and
      listed under ``aborted``; a trial further past the log is an
      :class:`AlignmentError`. Skipped when ``trials_per_block`` is None;
    * with ``clock`` (an :class:`~u19_alignment.behavior.IterationClock` or
      any ``(block, trial) -> (start, times)`` mapping), a logged trial that
      imaging started or stopped partway through, or that spans two
      acquisitions, is cleared too (:func:`trial_fully_imaged` over the frames
      from the trial's first labelled frame to its last), and listed under
      ``partly_imaged``, as U19-pipeline-matlab#72 does.

    These labels mark which header received a packet, so at a trial's onset
    the first labelled frame can have started just before the trial or run up
    to a frame late. Use the frame timestamps to decide which frames fall in a
    trial.

    Returns a dict with ``block``, ``trial`` and ``iteration`` (int64 arrays,
    one per frame) and the lists ``partly_imaged`` and ``aborted`` of
    ``(block, trial)``.
    """
    frames = acquisition.frames
    first_column = (
        frames["frame_number"] if "frame_number" in frames else frames["timestamp"]
    )
    n_frames = np.size(first_column)
    frame_acquisition = frames.get("acquisition_number")
    if frame_acquisition is not None:
        frame_acquisition = np.asarray(frame_acquisition)
    labels = np.zeros((3, n_frames), dtype="int64")
    packets = acquisition.packets
    frame_index = np.asarray(packets["frame_index"], dtype="int64")
    has_packet = np.zeros(n_frames, dtype=bool)
    first = np.ones(frame_index.size, dtype=bool)
    first[1:] = frame_index[1:] != frame_index[:-1]
    for row, name in enumerate(("block", "trial", "iteration")):
        labels[row, frame_index[first]] = np.asarray(packets[name])[first]
    has_packet[frame_index[first]] = True
    if has_packet.any():
        with_packet = np.flatnonzero(has_packet)
        interior = np.arange(with_packet[0], with_packet[-1] + 1)
        latest = with_packet[np.searchsorted(with_packet, interior, side="right") - 1]
        if frame_acquisition is not None:
            # a packet-less start of a new acquisition can't inherit an old trial
            same = frame_acquisition[interior] == frame_acquisition[latest]
            interior, latest = interior[same], latest[same]
        labels[:, interior] = labels[:, latest]

    aborted = []
    if trials_per_block is not None:
        run_blocks, runs = split_vec(labels[0])
        for block, (a, b) in zip(run_blocks.tolist(), runs, strict=True):
            if block < 1:
                continue
            n_trials = (
                trials_per_block[block - 1] if block <= len(trials_per_block) else 0
            )
            run_trials = labels[1, a : b + 1]
            last_trial = int(run_trials.max())
            if last_trial == n_trials + 1:
                erase = np.flatnonzero(run_trials == last_trial) + a
                labels[:, erase] = 0
                if (block, last_trial) not in aborted:
                    aborted.append((block, last_trial))
            elif last_trial > n_trials:
                raise AlignmentError(
                    f"frames carry trial {last_trial} of block {block}, which has "
                    f"only {n_trials} trials"
                )

    partly_imaged = []
    if clock is not None and has_packet.any():
        frame_times = np.asarray(frames["timestamp"], dtype="float64")
        frame_period = (
            float(np.median(np.diff(frame_times))) if frame_times.size > 1 else 0.0
        )
        packet_times = np.full(n_frames, np.nan)
        packet_times[frame_index[first]] = np.asarray(packets["timestamp"])[first]
        pairs = np.unique(labels[:2, labels[0] > 0], axis=1).T.tolist()
        for block, trial in pairs:
            in_trial = (labels[0] == block) & (labels[1] == trial)
            # D10: the span runs from the trial's first labelled frame to its last
            span = np.arange(np.argmax(in_trial), n_frames - np.argmax(in_trial[::-1]))
            _, iteration_times = clock.get((block, trial), (None, np.empty(0)))
            if not trial_fully_imaged(
                iteration_times,
                span,
                frame_times,
                packet_times,
                labels[2],
                frame_period,
                frame_acquisition,
            ):
                labels[:, in_trial] = 0
                partly_imaged.append((block, trial))
    return dict(
        block=labels[0],
        trial=labels[1],
        iteration=labels[2],
        partly_imaged=partly_imaged,
        aborted=aborted,
    )


def sync_imaging_behavior(tif_files, log=None, min_behavior_secs=MIN_BEHAVIOR_SECS):
    """Synchronize a sequence of ScanImage TIFFs with a ViRMEn behavior log.

    Port of imaging_pipeline.SyncImagingBehavior.makeTuples. The per-frame
    labels come from :func:`frame_labels`; this adds the file stitching, the
    checks and the MATLAB frame spans.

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
    ``files``: the list of :class:`FileSyncInfo` used, and ``partly_imaged``:
    the ``(block, trial)`` pairs cleared because imaging covered only part of
    them.
    """
    clock = IterationClock.from_log(log) if log is not None else None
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
            if info.packets is not None:
                info.packets = dict(
                    info.packets, timestamp=info.packets["timestamp"] + offset
                )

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
    frame_acq = np.concatenate([np.full(f.num_frames, f.acquisition) for f in files])

    if np.any(np.diff(frame_time) <= 0):
        raise ValueError(
            "Frame times are not in strictly ascending order. "
            "Are the file timestamps correct?"
        )

    # ---- Frames with no sync info get forward-filled (in frame_labels),
    # except the ambiguous no-data stretches at the very beginning and end of
    # the session; warn about long ones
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

    labelled = frame_labels(
        FramePackets(
            frames=dict(
                frame_number=sync_global,
                timestamp=frame_time,
                acquisition_number=frame_acq,
            ),
            packets=stitched_packets(files),
        ),
        clock.trials_per_block if clock is not None else None,
        clock,
    )
    sync_block = labelled["block"]
    sync_trial = labelled["trial"]
    sync_iter = labelled["iteration"]

    # ---- HACK (from MATLAB): forcibly terminated trials appear in the sync
    # stream but not in the behavior log; frame_labels erased them
    for j_block, max_trial in labelled["aborted"]:
        n_trials = clock.trials_per_block[j_block - 1] if j_block <= len(blocks) else 0
        warnings.warn(
            f"Nonexistent trial {max_trial} recorded in imaging data for "
            f"behavioral block {j_block} ({n_trials} trials); "
            "will assume that it was aborted.",
            stacklevel=2,
        )
    # trials that imaging only partly covered (it started or stopped during
    # them, or they fall in a gap between acquisitions) get no span, like
    # trials that were not imaged at all
    for i_block, i_trial in labelled["partly_imaged"]:
        warnings.warn(
            f"Block {i_block} trial {i_trial} was only "
            "partly imaged; it gets no frame span.",
            stacklevel=2,
        )

    if np.any((sync_block == 0) != (sync_trial == 0)):
        raise ValueError("Incompatible presence of block/trial synchronization info.")

    if blocks is not None:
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

    span_by_block, span_by_trial, span_by_iter = frame_spans(
        sync_block,
        sync_trial,
        sync_iter,
        clock.trials_per_block if clock is not None else None,
        # a block whose only imaged trials were partly imaged still lists them
        also_blocks={block for block, _ in labelled["partly_imaged"]},
    )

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
        "partly_imaged": labelled["partly_imaged"],
    }


def frame_spans(
    sync_block, sync_trial, sync_iter, trials_per_block=None, also_blocks=()
):
    """The MATLAB frame spans of each behavior block, trial and iteration.

    From the per-frame labels of :func:`frame_labels` (cleared trials have
    none). Spans are 1-based ``[first, last]`` frames over the concatenated
    frame axis; a block or trial with no frames gets a ``(0, 2)`` array. A
    trial's span runs from its first labelled frame to its last. Iteration
    spans keep MATLAB's quirk of being one greater than the absolute frame
    index (see below). ``trials_per_block`` (from the log) sets how many
    blocks and trials get an entry; without it, the largest labels do.
    As in MATLAB, only blocks with labelled frames add their trials to the
    trial and iteration lists; ``also_blocks`` adds blocks whose frames were
    all cleared (every imaged trial partly imaged), with empty spans.

    Returns ``(span_by_block, span_by_trial, span_by_iter)``; the trial and
    iteration lists run over all blocks' trials in order.
    """
    img_block, blk_brackets = split_vec(sync_block)
    n_blocks = (
        len(trials_per_block) if trials_per_block is not None else int(sync_block.max())
    )
    span_by_block = [np.zeros((0, 2), dtype=np.int64)] * n_blocks
    span_by_trial = []
    span_by_iter = []

    for i_block in range(1, n_blocks + 1):
        run = np.flatnonzero(img_block == i_block)
        if run.size == 0 and i_block not in also_blocks:
            continue
        if run.size:
            a, b = blk_brackets[run[0], 0], blk_brackets[run[-1], 1]
        else:
            a, b = 0, -1

        # One block may resume after packet-less frames at an acquisition restart.
        block_trials = np.where(
            sync_block[a : b + 1] == i_block, sync_trial[a : b + 1], 0
        )
        trial_vals, trial_brackets = split_vec(block_trials)
        trial_brackets = trial_brackets + a  # absolute 0-based
        n_trials = (
            trials_per_block[i_block - 1]
            if trials_per_block is not None
            else int(trial_vals.max(initial=0))
        )
        trial_span = [np.zeros((0, 2), dtype=np.int64)] * n_trials
        for t_val, (ta, tb) in zip(trial_vals, trial_brackets, strict=True):
            if t_val > 0:
                previous = trial_span[t_val - 1]
                first = previous[0] if previous.size else ta + 1
                trial_span[t_val - 1] = np.array([first, tb + 1])  # 1-based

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

    return span_by_block, span_by_trial, span_by_iter

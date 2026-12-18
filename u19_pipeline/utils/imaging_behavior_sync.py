"""Python port of the MATLAB imaging<->behavior synchronization.

This reimplements, with tifffile instead of a libtiff MEX, the pipeline that
has been used since ~2018 to attach ViRMEn behavior coordinates to every
two-photon / mesoscope frame:

* ``getSyncInfo`` (U19-pipeline-matlab/utils/imagingSync/getSyncInfo.cpp):
  parses each ScanImage TIFF frame's ImageDescription tag and extracts
  ``acquisitionNumbers``, ``epoch``, ``frameTimestamps_sec`` and the first
  ``I2CData`` packet -> ported here as :func:`parse_scanimage_sync`.

* ``imaging_pipeline.SyncImagingBehavior.makeTuples``
  (U19-pipeline-matlab/schemas/+imaging_pipeline/SyncImagingBehavior.m):
  stitches the per-file sync streams together, forward-fills frames that
  received no I2C packet, sanity-checks against the behavior log and builds
  the per-frame block/trial/iteration vectors and the frame-span tables
  stored in ``u19_imaging_pipeline.SyncImagingBehavior``
  -> ported here as :func:`sync_imaging_behavior`.

The I2C payload is produced on the ViRMEn side by
``updateDAQSyncSignals([block, trial, iteration])`` (ViRMEn/experiments/
common/updateDAQSyncSignals.m), which bit-bangs the three values over two
NI-DAQ digital lines (ViRMEn/experiments/daq/nidaqI2C.cpp).  ScanImage
receives them on its I2C input and stamps each packet into the header of the
frame being acquired when it arrived.  Each value is a little-endian uint16,
so a packet is 6 bytes: ``[block, trial, iteration]``.

Output field names and index conventions (1-based frame indices, and the
iteration-span offset quirk) intentionally match the MATLAB code so results
are directly comparable with existing database entries.
"""

import re
import warnings
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np

I2C_DTYPE = np.dtype('<u2')     # matches getSyncInfo(..., 'uint16') in MATLAB
I2C_VALUES_PER_PACKET = 3       # [block, trial, iteration]

# for assuming that frames with no sync data are actually within some
# abnormally long behavioral iteration (cfg.minBehaviorSecs in MATLAB)
MIN_BEHAVIOR_SECS = 2.0

_RE_ACQ = re.compile(r'acquisitionNumbers = (\S+)')
_RE_FRAME_TS = re.compile(r'frameTimestamps_sec = (\S+)')
_RE_EPOCH = re.compile(r'epoch = \[([^\]]*)\]')
_RE_I2C = re.compile(r'I2CData = (\{.*)')
_RE_I2C_PACKET = re.compile(r'\{([0-9.eE+-]+)\s*,\s*\[([^\]]*)\]\}')
_RE_FILE_ACQ = re.compile(r'_([0-9]+)_[0-9]+\.[^.]+$')


@dataclass
class FileSyncInfo:
    """Per-TIFF-file synchronization info (output of ``getSyncInfo``)."""

    movie_file: str
    acquisition: int
    epoch: datetime                 # wall clock time of frame-clock zero
    frame_time: np.ndarray          # frameTimestamps_sec, one per frame
    sync_time: np.ndarray           # I2C packet timestamp per frame, NaN if none
    block: np.ndarray               # per-frame block number, 0 if no packet
    trial: np.ndarray               # per-frame trial number, 0 if no packet
    iteration: np.ndarray           # per-frame iteration number, 0 if no packet
    num_frames: int = 0
    clock_time: np.ndarray = field(default=None)   # absolute frame times (datetime64)

    def __post_init__(self):
        self.num_frames = len(self.frame_time)


def _decode_i2c_bytes(byte_str):
    """Decode one I2C packet's byte list into (block, trial, iteration).

    ScanImage prints the raw bytes, e.g. ``[1,0,1,0,83,2]`` (older versions
    use spaces as separators).  The values are little-endian uint16.
    """
    raw = np.array([int(b) for b in re.split(r'[\s,]+', byte_str.strip()) if b],
                   dtype=np.uint8)
    if raw.size % I2C_DTYPE.itemsize:
        raise ValueError(f'I2C packet has {raw.size} bytes, '
                         f'not a multiple of {I2C_DTYPE.itemsize}')
    return raw.view(I2C_DTYPE).astype(np.int64)


def parse_scanimage_sync(tif_path):
    """Extract per-frame sync metadata from a ScanImage TIFF.

    Port of getSyncInfo.cpp: for every frame (TIFF page) read the
    ImageDescription tag and pull out the frame timestamp and the *first*
    I2C packet, if any.  Frames without a packet get sync_time = NaN and
    block/trial/iteration = 0.
    """
    import tifffile

    tif_path = str(tif_path)
    n_values = None
    frame_time, sync_time, data_rows = [], [], []
    acquisition, epoch = None, None

    with tifffile.TiffFile(tif_path) as tif:
        for i_page, page in enumerate(tif.pages):
            desc = page.description

            if i_page == 0:
                m = _RE_ACQ.search(desc)
                acquisition = int(float(m.group(1))) if m else 0
                m = _RE_EPOCH.search(desc)
                if not m:
                    raise ValueError(f'Failed to parse epoch in frame 1 of {tif_path}')
                y, mo, d, h, mi, s = [float(x) for x in m.group(1).split()]
                epoch = datetime(int(y), int(mo), int(d), int(h), int(mi),
                                 int(s), int(round((s % 1) * 1e6)))

            m = _RE_FRAME_TS.search(desc)
            if not m:
                raise ValueError(f'Failed to parse frameTimestamps_sec '
                                 f'in frame {i_page + 1} of {tif_path}')
            frame_time.append(float(m.group(1)))

            m = _RE_I2C.search(desc)
            packets = _RE_I2C_PACKET.findall(m.group(1)) if m else []
            if packets:
                # MATLAB getSyncInfo retains only the first packet of a frame
                ts, byte_str = packets[0]
                values = _decode_i2c_bytes(byte_str)
                if n_values is None:
                    n_values = len(values)
                elif len(values) != n_values:
                    raise ValueError(
                        f'Inconsistent number of I2CData entries {len(values)} '
                        f'(expected {n_values}) in frame {i_page + 1} of {tif_path}')
                sync_time.append(float(ts))
                data_rows.append(values)
            else:
                sync_time.append(np.nan)
                data_rows.append(None)

    n_frames = len(frame_time)
    if n_values is None:
        # no I2C packet in the whole file
        block = trial = iteration = np.zeros(n_frames, dtype=np.int64)
    else:
        if n_values < I2C_VALUES_PER_PACKET:
            raise ValueError(f'I2C packets in {tif_path} carry {n_values} values; '
                             f'expected at least {I2C_VALUES_PER_PACKET} '
                             f'(block, trial, iteration)')
        data = np.zeros((n_frames, n_values), dtype=np.int64)
        for i, row in enumerate(data_rows):
            if row is not None:
                data[i] = row
        block, trial, iteration = data[:, 0], data[:, 1], data[:, 2]

    return FileSyncInfo(
        movie_file=tif_path,
        acquisition=acquisition,
        epoch=epoch,
        frame_time=np.asarray(frame_time),
        sync_time=np.asarray(sync_time),
        block=block.copy(),
        trial=trial.copy(),
        iteration=iteration.copy(),
    )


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


def load_behavior_log(mat_path):
    """Load a ViRMEn behavior .mat file and return the ``log`` struct."""
    from scipy.io import loadmat
    mat = loadmat(str(mat_path), squeeze_me=True, struct_as_record=False)
    return mat['log']


def _as_list(x):
    """scipy squeeze_me collapses length-1 struct arrays; always get a list."""
    return [x] if np.ndim(x) == 0 else list(x)


def _trial_fully_imaged(trial, frames, frame_time, sync_time, sync_iter,
                        frame_acq, frame_period):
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
    return (acq_time[0] - frame_period <= offset + t[0]
            and offset + t[-1] <= acq_time[-1] + frame_period)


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
            warnings.warn('Sync data was not found', stacklevel=2)
            return None

        # trust the acquisition number embedded in the file name over the header
        m = _RE_FILE_ACQ.search(str(tif_file))
        if m:
            file_acquis = int(m.group(1))
            if file_acquis != info.acquisition:
                warnings.warn(
                    f'Acquisition number according to file name ({file_acquis}) '
                    f'not equal to that stored ({info.acquisition}) in file {tif_file}.',
                    stacklevel=2)
                info.acquisition = file_acquis

        # express all times relative to the first file's epoch
        if i_file == 0:
            ref_epoch = info.epoch
        else:
            offset = (info.epoch - ref_epoch).total_seconds()
            info.frame_time = info.frame_time + offset
            info.sync_time = info.sync_time + offset

        info.clock_time = (np.datetime64(info.epoch, 'ms')
                           + np.round(info.frame_time).astype('timedelta64[s]'))

        if info.acquisition > current_acquis:
            current_acquis = info.acquisition
            total_frames = 0
        elif info.acquisition < current_acquis:
            raise ValueError('Encountered decreasing acquisition number while '
                             'processing supposedly sorted files.')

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
        raise ValueError('Frame times are not in strictly ascending order. '
                         'Are the file timestamps correct?')

    # ---- Patch frames with no sync info (forward-fill), omitting the
    # ambiguous no-data stretches at the very beginning and end of the session
    no_sync_val, brackets = split_vec(np.isnan(sync_time).astype(int))
    interior = ((no_sync_val == 1)
                & (brackets[:, 0] > 0)
                & (brackets[:, 1] < frame_time.size - 1))
    i1, i2 = brackets[interior, 0], brackets[interior, 1]

    delta_time = frame_time[i2 + 1] - frame_time[i1]
    poor = delta_time > min_behavior_secs
    if np.any(poor):
        warnings.warn('long lags encountered between synching timestamps: '
                      f'{delta_time[poor]}', stacklevel=2)

    for a, b in zip(i1, i2, strict=True):
        # A packet-less start of a new acquisition cannot inherit an old trial.
        end = min(b + 1, np.searchsorted(frame_acq, frame_acq[a - 1], side='right'))
        sync_block[a:end] = sync_block[a - 1]
        sync_trial[a:end] = sync_trial[a - 1]
        sync_iter[a:end] = sync_iter[a - 1]

    if np.any((sync_block == 0) != (sync_trial == 0)):
        raise ValueError('Incompatible presence of block/trial synchronization info.')

    # ---- HACK (from MATLAB): forcibly terminated trials appear in the sync
    # stream but not in the behavior log; erase them
    if blocks is not None:
        img_block, blk_brackets = split_vec(sync_block)
        for j_block, (a, b) in zip(img_block, blk_brackets, strict=True):
            if j_block < 1:
                continue
            n_trials = np.size(blocks[j_block - 1].trial)
            max_trial = sync_trial[a:b + 1].max()
            if max_trial == n_trials + 1:
                warnings.warn(
                    f'Nonexistent trial {max_trial} recorded in imaging data for '
                    f'behavioral block {j_block} ({n_trials} trials); '
                    'will assume that it was aborted.', stacklevel=2)
                erase = np.flatnonzero(sync_trial[a:b + 1] == max_trial) + a
                sync_block[erase] = 0
                sync_trial[erase] = 0
                sync_iter[erase] = 0
            elif max_trial > n_trials:
                raise ValueError(
                    f'Trial {max_trial} recorded in imaging data for behavioral '
                    f'block {j_block} which only has {n_trials} trials.')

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
                raise ValueError('Expected blocks recorded during imaging '
                                 'to be non-decreasing.')
            block_starts = []
            for blk in blocks:
                y, mo, d, h, mi, s = np.asarray(blk.start, dtype=float)
                block_starts.append(datetime(int(y), int(mo), int(d), int(h),
                                             int(mi), int(s),
                                             int(round((s % 1) * 1e6))))
            if sorted(block_starts) != block_starts:
                raise ValueError('Behavioral block start times are not sorted.')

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
        block_trials = np.where(sync_block[a:b + 1] == i_block, sync_trial[a:b + 1], 0)
        trial_vals, trial_brackets = split_vec(block_trials)
        trial_brackets = trial_brackets + a            # absolute 0-based
        n_trials = (np.size(blocks[i_block - 1].trial)
                    if blocks is not None else int(trial_vals.max()))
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
                        trials[i_trial], np.arange(tspan[0] - 1, tspan[1]),
                        frame_time, sync_time, sync_iter, frame_acq, frame_period):
                    warnings.warn(f'Block {i_block} trial {i_trial + 1} was only '
                                  'partly imaged; it gets no frame span.', stacklevel=2)
                    erase = (sync_block == i_block) & (sync_trial == i_trial + 1)
                    sync_block[erase] = 0
                    sync_trial[erase] = 0
                    sync_iter[erase] = 0
                    trial_span[i_trial] = np.zeros((0, 2), dtype=np.int64)

        # Block spans cover only frames retained for behavioral analysis.
        retained = np.flatnonzero(sync_block == i_block)
        span_by_block[i_block - 1] = (retained[[0, -1]] + 1 if retained.size
                                      else np.zeros((0, 2), dtype=np.int64))

        for i_trial in range(n_trials):
            tspan = trial_span[i_trial]
            if tspan.size == 0:
                span_by_iter.append(np.zeros((0, 2), dtype=np.int64))
                continue
            ta, tb = tspan[0] - 1, tspan[1] - 1        # back to 0-based
            iter_vals, iter_brackets = split_vec(sync_iter[ta:tb + 1])
            n_iter = int(iter_vals.max())
            iteration = np.zeros((n_iter, 2), dtype=np.int64)
            sel = iter_vals > 0
            iteration[iter_vals[sel] - 1] = iter_brackets[sel] + 1  # 1-based, rel.

            # iterations without info fall in the same frame as the previous one
            no_info, nb = split_vec((iteration[:, 0] < 1).astype(int))
            for v, (na, nbend) in zip(no_info, nb, strict=True):
                if v == 1 and na > 0:
                    iteration[na:nbend + 1] = iteration[na - 1]

            # NOTE: MATLAB stores iteration spans as (run index within the
            # trial) + (trial span start), i.e. one greater than the absolute
            # 1-based frame index used by the trial/block spans.  Kept as-is
            # for compatibility with existing database entries.
            span_by_iter.append(iteration + tspan[0])

        span_by_trial.extend(trial_span)

    return {
        'sync_im_frame': sync_frame,
        'sync_im_frame_global': sync_global,
        'sync_behav_block_by_im_frame': sync_block,
        'sync_behav_trial_by_im_frame': sync_trial,
        'sync_behav_iter_by_im_frame': sync_iter,
        'sync_im_frame_span_by_behav_block': span_by_block,
        'sync_im_frame_span_by_behav_trial': span_by_trial,
        'sync_im_frame_span_by_behav_iter': span_by_iter,
        'files': files,
    }


def behavior_times_by_page(sync, log):
    """Behavior-clock time of each page's I2C packet, NaN where there is none.

    A page gets a time when its packet names a (block, trial, iteration) that
    exists in the behavior log: ``trial.start + trial.time[iteration - 1]``.
    Original packet labels are used even when partial trials have no frame span.
    Pages without a packet or with indices missing from the log get NaN.
    """
    blocks = _as_list(log.block)
    files = sync['files']
    sync_time = np.concatenate([f.sync_time for f in files])
    if all(isinstance(f, FileSyncInfo) for f in files):
        block = np.concatenate([f.block for f in files])
        trial = np.concatenate([f.trial for f in files])
        iteration = np.concatenate([f.iteration for f in files])
    else:
        # Support sync dictionaries whose files contain only timing metadata.
        block = sync['sync_behav_block_by_im_frame']
        trial = sync['sync_behav_trial_by_im_frame']
        iteration = sync['sync_behav_iter_by_im_frame']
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
        raise ValueError('The behavior log contains no iterations.')
    # page p covers [page_t[p], page_t[p + 1]); the 1 us tolerance keeps an
    # iteration that lands exactly on a page start (up to fit round-off) in
    # that page rather than the one before
    tol = 1e-6
    first = int(np.searchsorted(page_t, min(starts) + tol, side='right')) - 1
    last = int(np.searchsorted(page_t, max(ends) + tol, side='right')) - 1
    first, last = max(first, 0), min(last, page_t.size - 1)
    if last < 0 or first > page_t.size - 1 or last < first:
        raise ValueError('The behavior log does not overlap the imaging.')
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
    frame_time = np.concatenate([f.frame_time for f in sync['files']])
    sync_time = np.concatenate([f.sync_time for f in sync['files']])
    behav_t = behavior_times_by_page(sync, log)

    valid = ~np.isnan(behav_t)
    if valid.sum() < 2:
        raise ValueError('Not enough synchronized frames to fit a clock mapping.')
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


def _main(argv=None):
    import argparse

    parser = argparse.ArgumentParser(
        description='Synchronize ScanImage TIFF(s) with a ViRMEn behavior log.')
    parser.add_argument('tif_files', nargs='+', help='TIFF files in acquisition order')
    parser.add_argument('--behavior-mat', help='ViRMEn behavior .mat file')
    args = parser.parse_args(argv)

    log = load_behavior_log(args.behavior_mat) if args.behavior_mat else None
    sync = sync_imaging_behavior(args.tif_files, log)
    if sync is None:
        return

    n = sync['sync_im_frame'].size
    blk = sync['sync_behav_block_by_im_frame']
    tri = sync['sync_behav_trial_by_im_frame']
    itr = sync['sync_behav_iter_by_im_frame']
    print(f'{len(sync["files"])} file(s), {n} frames')
    print(f'frames with behavior info: {np.count_nonzero(blk > 0)} '
          f'({100 * np.count_nonzero(blk > 0) / n:.1f}%)')
    for b in np.unique(blk[blk > 0]):
        t_in_b = tri[blk == b]
        print(f'  block {b}: trials {t_in_b.min()}-{t_in_b.max()}, '
              f'frames {np.flatnonzero(blk == b)[0] + 1}-{np.flatnonzero(blk == b)[-1] + 1}')
    for span, label in [(sync['sync_im_frame_span_by_behav_trial'][:5], 'trial')]:
        for i, s in enumerate(span):
            print(f'  {label} {i + 1} frame span: {s.tolist() if s.size else "(not imaged)"}')
    if log is not None:
        ts, slope, offset, res = frame_times_on_behavior_clock(sync, log)
        print(f'behavior-clock fit: slope={slope:.9f}, offset={offset:.3f}s, '
              f'residual std={res * 1000:.1f} ms')
        print(f'frame 1 behavior time: {ts[0]:.3f}s, last: {ts[-1]:.3f}s')
        retained = np.flatnonzero(blk > 0)
        if retained.size:
            first = retained[0]
            print(f'iteration {itr[first]} of trial {tri[first]} is the first synced frame')


if __name__ == '__main__':
    _main()

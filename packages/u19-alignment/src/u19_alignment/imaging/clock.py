"""Imaging-clock -> behavior-clock fit from the frames' I2C packets.

Each I2C packet names a logged iteration ``(block, trial, iteration)``, whose
time on ViRMEn's elapsed clock the log gives (:class:`IterationClock`), and
carries its arrival time on the ScanImage clock. :func:`fit_clock` fits a line
``scanimage_time = slope * elapsed + intercept`` through those pairs, one line
per ScanImage acquisition (each acquisition restarts the ScanImage clock).

The fit:

* uses every packet, not only the first one of each frame;
* leaves out each trial's first iteration, whose packet is always sent late
  (ViRMEn sets the trial up between stamping the time and sending it);
* starts with ordinary least squares, then rejects packets further from the
  median residual than ``max(5 x MAD, 5 ms)`` (MAD scaled by 1.4826, over the
  kept packets) and refits on the rest, until the kept set stops changing;
* checks the result: the clocks may differ in rate by at most 100 ppm, at most
  5 % of the fitted packets may be rejected, and the 1st and 95th percentiles
  of the fitted packets' residuals must be within 10 ms. Beyond these one line
  doesn't relate the two clocks and a person needs to look at the session.
  (The 95th, not the 99th: ScanImage stamps packets in ~10 ms steps on some
  rigs, which spreads residuals over +-5 ms, and about 1 % of packets arrive
  10 ms to 1 s late during stalls. Packets are never early.)

With ``strict=False`` (the DataJoint path) those checks warn instead of
raising, and fewer than 100 packets is allowed down to two.
"""

import warnings
from dataclasses import dataclass

import numpy as np

from u19_alignment.behavior import IterationClock
from u19_alignment.imaging.headers import FileSyncInfo, stitched_packets

MIN_PACKETS = 100
# Rejection follows the Python port of the pipeline's sync: more than max(5 MADs,
# 5 ms) from the line, until the kept set stops changing. The canonical MATLAB
# fits no line; it only labels frames.
_REJECT_MADS, _REJECT_FLOOR_SECONDS = 5.0, 0.005
_MAX_PASSES = 50
# Beyond these the two clocks aren't related by a line.
MAX_RATE_DIFFERENCE_PPM = 100.0
MAX_REJECTED_FRACTION = 0.05
# The bulk of the fitted packets must sit within this of the line: the 1st
# percentile of their residuals (packets are never early, so early residuals
# mean the line is wrong) and the 95th (packets stamped late by stalls make up
# about 1 % on some rigs, so the 99th would gate on the stalls, not the line).
MAX_RESIDUAL_SECONDS = 0.010
RESIDUAL_PERCENTILES = (1, 95)

# The old names of the rejection constants.
_OUTLIER_MADS, _OUTLIER_FLOOR_S = _REJECT_MADS, _REJECT_FLOOR_SECONDS

METHOD = (
    "A straight line from each packet's logged iteration time on ViRMEn's elapsed "
    "clock to its arrival on the ScanImage clock. Each trial's first iteration is "
    "excluded. Start with ordinary least squares. Then reject packets further from "
    "the median residual than max(5 x MAD, 5 ms), with MAD scaled by 1.4826 and "
    "taken over the kept packets, refit by least squares on the rest, and repeat "
    "until the kept set stops changing."
)


class AlignmentError(ValueError):
    """The packets don't tie these frames to this log."""


class AlignmentWarning(UserWarning):
    """A quality check failed, but the caller asked for a warning (``strict=False``)."""


@dataclass(frozen=True)
class ClockFit:
    """scanimage_time = slope * elapsed + intercept, from packets matched to logged iterations."""

    slope: float
    intercept: float
    used: np.ndarray  # per packet, whether it was fit
    n_packets: int
    n_first_iteration: int
    n_rejected: int
    residual_ms: dict  # over all packets, including rejected ones
    kept_std_ms: float
    within_5ms_fraction: float
    # The quality checks that failed, when fit with strict=False (empty otherwise).
    qc_failures: tuple = ()

    def to_elapsed(self, scanimage_time):
        """ScanImage times on ViRMEn's elapsed clock."""
        return (
            np.asarray(scanimage_time, dtype="float64") - self.intercept
        ) / self.slope


def _fail(message, strict, failures):
    if strict:
        raise AlignmentError(message)
    failures.append(message)
    warnings.warn(message, AlignmentWarning, stacklevel=3)


def fit_clock(times, elapsed, iterations, *, strict=True):
    """Fit the line, rejecting late packets. A trial's first iteration isn't fit, because it's always sent late.

    ``times`` are the packets' ScanImage arrival times, ``elapsed`` their logged
    iteration times (:func:`match_packets`) and ``iterations`` their iteration
    numbers. With ``strict=False`` the quality checks and the 100-packet
    minimum warn (:class:`AlignmentWarning`) instead of raising; fewer than two
    usable packets is always an :class:`AlignmentError`.
    """
    times, elapsed, iterations = (np.asarray(v) for v in (times, elapsed, iterations))
    times = times.astype("float64")
    elapsed = elapsed.astype("float64")
    failures = []
    eligible = iterations > 1
    if eligible.sum() < 2:
        raise AlignmentError(
            "Not enough synchronized frames to fit a clock mapping: only "
            f"{eligible.sum()} usable I2C packets match the log"
        )
    if times.size < MIN_PACKETS:
        _fail(
            f"only {times.size} I2C packets match the log, too few to fit the clocks; "
            f"{MIN_PACKETS} are needed",
            strict,
            failures,
        )
    elif eligible.sum() < MIN_PACKETS:
        _fail(
            f"only {eligible.sum()} usable I2C packets match the log; "
            f"{MIN_PACKETS} are needed",
            strict,
            failures,
        )
    center = elapsed.mean()
    keep = eligible.copy()
    slope, intercept = np.polyfit(elapsed[keep] - center, times[keep], 1)
    for _ in range(_MAX_PASSES):
        residual = times - (slope * (elapsed - center) + intercept)
        middle = np.median(residual[keep])
        mad = 1.4826 * np.median(np.abs(residual[keep] - middle))
        new_keep = eligible & (
            np.abs(residual - middle) <= max(_REJECT_MADS * mad, _REJECT_FLOOR_SECONDS)
        )
        # never reject down to fewer than two packets
        if np.array_equal(new_keep, keep) or new_keep.sum() < 2:
            break
        keep = new_keep
        slope, intercept = np.polyfit(elapsed[keep] - center, times[keep], 1)
    intercept = intercept - slope * center
    residual = times - (slope * elapsed + intercept)
    ppm = abs(slope - 1) * 1e6
    if ppm > MAX_RATE_DIFFERENCE_PPM:
        _fail(
            f"the clocks differ in rate by {ppm:.0f} ppm, more than the "
            f"{MAX_RATE_DIFFERENCE_PPM:.0f} ppm allowed",
            strict,
            failures,
        )
    n_rejected = int(eligible.sum() - keep.sum())
    if n_rejected > MAX_REJECTED_FRACTION * eligible.sum():
        _fail(
            f"{n_rejected} of {eligible.sum()} packets are off the line, so one line "
            "doesn't fit this session",
            strict,
            failures,
        )
    low, high = np.percentile(residual[eligible], RESIDUAL_PERCENTILES)
    if max(abs(low), abs(high)) > MAX_RESIDUAL_SECONDS:
        _fail(
            f"packets are {low * 1e3:.1f} to {high * 1e3:.1f} ms from the line "
            f"(percentiles {RESIDUAL_PERCENTILES[0]} and {RESIDUAL_PERCENTILES[1]}), "
            "so one line doesn't fit this session",
            strict,
            failures,
        )
    p1, p50, p95, p99 = np.percentile(residual, [1, 50, 95, 99]) * 1e3
    return ClockFit(
        slope=float(slope),
        intercept=float(intercept),
        used=keep,
        n_packets=int(times.size),
        n_first_iteration=int((~eligible).sum()),
        n_rejected=n_rejected,
        residual_ms=dict(
            min=float(residual.min() * 1e3),
            p1=float(p1),
            p50=float(p50),
            p95=float(p95),
            p99=float(p99),
            max=float(residual.max() * 1e3),
        ),
        kept_std_ms=float(residual[keep].std() * 1e3),
        within_5ms_fraction=float((np.abs(residual) < 0.005).mean()),
        qc_failures=tuple(failures),
    )


def match_packets(packets, clock, *, on_unmatched="raise"):
    """The elapsed time of each packet's iteration. Every packet must be a logged iteration, in order.

    ``packets`` is a table (dict of equal-length arrays) with ``block``,
    ``trial`` and ``iteration`` columns; ``clock`` maps ``(block, trial)`` to
    ``(start, iteration times)`` (an :class:`IterationClock`).

    ``on_unmatched="raise"`` (default): a packet naming an iteration the log
    doesn't hold is an :class:`AlignmentError` ("wrong log?"), and so are
    packets out of order. ``on_unmatched="skip"``: such a packet gets NaN, and
    packets out of order only warn; the order check looks at matched packets.
    """
    if on_unmatched not in ("raise", "skip"):
        raise ValueError(
            f"on_unmatched must be 'raise' or 'skip', not {on_unmatched!r}"
        )
    strict = on_unmatched == "raise"
    blocks = np.asarray(packets["block"])
    trials = np.asarray(packets["trial"])
    iterations = np.asarray(packets["iteration"])
    elapsed = np.full(blocks.size, np.nan)
    for position, (block, trial, iteration) in enumerate(
        zip(blocks.tolist(), trials.tolist(), iterations.tolist(), strict=True)
    ):
        start, times = clock.get((block, trial), (None, ()))
        if start is None or not 1 <= iteration <= len(times):
            if strict:
                raise AlignmentError(
                    f"no logged iteration for I2C packet {position}: block {block}, "
                    f"trial {trial}, iteration {iteration}. Is this the wrong log for "
                    "these TIFFs?"
                )
            continue
        elapsed[position] = start + times[iteration - 1]
    matched = np.flatnonzero(~np.isnan(elapsed))
    order = np.stack((blocks, trials, iterations), axis=1)[matched]
    if len(order) > 1:
        differences = order[1:] - order[:-1]
        first_change = np.argmax(differences != 0, axis=1)
        step = differences[np.arange(len(differences)), first_change]
        if np.any(step <= 0):
            message = (
                "I2C packets are out of order at packet "
                f"{int(matched[np.argmax(step <= 0) + 1])}"
            )
            if strict:
                raise AlignmentError(message)
            warnings.warn(message, AlignmentWarning, stacklevel=2)
    return elapsed


@dataclass(frozen=True)
class FrameTimes:
    """Frames on ViRMEn's elapsed clock, from one fit per ScanImage acquisition and ViRMEn run."""

    times: (
        np.ndarray
    )  # per frame, on its run's elapsed clock; NaN where nothing was fit
    run: np.ndarray  # per frame, the ViRMEn clock run of its fit (0 where none)
    fits: dict  # (acquisition, run) -> ClockFit, in that order


def fit_frame_times(
    frame_time,
    frame_acquisition,
    packets,
    clock,
    *,
    strict=True,
    on_unmatched="raise",
):
    """Every frame's time on ViRMEn's elapsed clock, from one clock fit per acquisition and ViRMEn run.

    ``frame_time`` and ``frame_acquisition`` are per frame; ``packets`` is a
    table with ``frame_index`` (into the frames), ``timestamp`` (same clock as
    ``frame_time``), ``block``, ``trial`` and ``iteration`` columns; ``clock``
    is an :class:`IterationClock`.

    Each ScanImage acquisition restarts the ScanImage clock, and a ViRMEn
    restart within one log restarts the elapsed clock
    (:attr:`IterationClock.block_runs`), so packets are fit separately for
    each (acquisition, run) pair. A frame takes the fit of the run of the
    latest matched packet at or before it in its acquisition (frames before
    the first packet take the first run's), and its time is on that run's
    elapsed clock.

    With ``strict=False`` an acquisition or run that can't be fit warns and
    its frames get NaN (an :class:`AlignmentError` if nothing can be fit).
    """
    frame_time = np.asarray(frame_time, dtype="float64")
    frame_acquisition = np.asarray(frame_acquisition)
    frame_index = np.asarray(packets["frame_index"], dtype=int)
    order = np.argsort(frame_index, kind="stable")
    packets = {name: np.asarray(column)[order] for name, column in packets.items()}
    frame_index = frame_index[order]
    packet_acquisition = frame_acquisition[frame_index]
    run_of = getattr(clock, "run", lambda block: 1)
    times = np.full(frame_time.size, np.nan)
    frame_run = np.zeros(frame_time.size, dtype=int)
    fits, errors = {}, []

    def failed(message):
        error = AlignmentError(message)
        if strict:
            raise error
        errors.append(error)
        warnings.warn(message, AlignmentWarning, stacklevel=3)

    for acquisition in np.unique(frame_acquisition).tolist():
        in_acquisition = packet_acquisition == acquisition
        sub = {name: column[in_acquisition] for name, column in packets.items()}
        elapsed = match_packets(sub, clock, on_unmatched=on_unmatched)
        matched = ~np.isnan(elapsed)
        if not matched.any():
            failed(
                "Not enough synchronized frames to fit a clock mapping: no I2C "
                f"packet of acquisition {acquisition} matches the log"
            )
            continue
        packet_run = np.array([run_of(int(block)) for block in sub["block"]], dtype=int)
        for run in np.unique(packet_run[matched]).tolist():
            use = matched & (packet_run == run)
            try:
                fits[(acquisition, run)] = fit_clock(
                    sub["timestamp"][use],
                    elapsed[use],
                    sub["iteration"][use],
                    strict=strict,
                )
            except AlignmentError as error:
                where = f"acquisition {acquisition}" + (
                    f", ViRMEn run {run}"
                    if max(getattr(clock, "block_runs", None) or [1]) > 1
                    else ""
                )
                failed(f"{where} can't be put on the behavior clock: {error}")
        frames = np.flatnonzero(frame_acquisition == acquisition)
        anchors = sub["frame_index"][matched]
        latest = np.searchsorted(anchors, frames, side="right") - 1
        run_here = packet_run[matched][np.maximum(latest, 0)]
        for run in np.unique(run_here).tolist():
            fit = fits.get((acquisition, run))
            if fit is None:
                continue
            these = frames[run_here == run]
            times[these] = fit.to_elapsed(frame_time[these])
            frame_run[these] = run
    if not fits:
        raise errors[0]
    return FrameTimes(times=times, run=frame_run, fits=fits)


def _sync_frames_and_packets(sync):
    """Per-frame times and acquisitions, and the packet table, of a ``sync_imaging_behavior`` result.

    Uses :func:`~u19_alignment.imaging.headers.stitched_packets` for
    :class:`FileSyncInfo` files. Files with timing fields only take each
    frame's first packet from the sync dict's per-frame labels.
    """
    files = sync["files"]
    frame_time = np.concatenate(
        [np.asarray(f.frame_time, dtype="float64") for f in files]
    )
    frame_acquisition = np.concatenate(
        [np.full(np.size(f.frame_time), getattr(f, "acquisition", 1)) for f in files]
    )
    if all(isinstance(f, FileSyncInfo) for f in files):
        return frame_time, frame_acquisition, stitched_packets(files)
    sync_time = np.concatenate(
        [np.asarray(f.sync_time, dtype="float64") for f in files]
    )
    block = np.asarray(sync["sync_behav_block_by_im_frame"])
    trial = np.asarray(sync["sync_behav_trial_by_im_frame"])
    iteration = np.asarray(sync["sync_behav_iter_by_im_frame"])
    has = np.flatnonzero(~np.isnan(sync_time))
    packets = dict(
        frame_index=has,
        timestamp=sync_time[has],
        block=np.asarray(block, dtype=np.int64)[has],
        trial=np.asarray(trial, dtype=np.int64)[has],
        iteration=np.asarray(iteration, dtype=np.int64)[has],
    )
    return frame_time, frame_acquisition, packets


def _clock(log):
    return log if isinstance(log, IterationClock) else IterationClock.from_log(log)


def behavior_times_by_page(sync, log):
    """Behavior-clock time of each page's first I2C packet, NaN where there is none.

    A page gets a time when its first packet names a (block, trial, iteration)
    that the log holds, including the trial in progress when the log was
    saved: ``trial.start + trial.time[iteration - 1]``. Original packet labels
    are used even when partial trials have no frame span.
    """
    clock = _clock(log)
    files = sync["files"]
    sync_time = np.concatenate(
        [np.asarray(f.sync_time, dtype="float64") for f in files]
    )
    if all(isinstance(f, FileSyncInfo) for f in files):
        block = np.concatenate([f.block for f in files])
        trial = np.concatenate([f.trial for f in files])
        iteration = np.concatenate([f.iteration for f in files])
    else:
        block = sync["sync_behav_block_by_im_frame"]
        trial = sync["sync_behav_trial_by_im_frame"]
        iteration = sync["sync_behav_iter_by_im_frame"]
    behav_t = np.full(sync_time.size, np.nan)
    for i in np.flatnonzero(~np.isnan(sync_time)):
        start, times = clock.get((int(block[i]), int(trial[i])), (None, ()))
        itr = int(iteration[i])
        if start is not None and 1 <= itr <= len(times):
            behav_t[i] = start + times[itr - 1]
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
    clock = _clock(log)
    page_t, *_ = frame_times_on_behavior_clock(sync, clock)
    starts, ends = [], []
    for key, (start, t) in clock.items():
        if key == clock.in_progress:
            continue
        if t.size and np.isfinite(start):
            starts.append(start + t[0])
            ends.append(start + t[-1])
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


def frame_times_on_behavior_clock(sync, log, *, strict=False, on_unmatched="skip"):
    """Per-frame timestamps on the ViRMEn behavior clock, for NWB alignment.

    ``sync`` is a :func:`~u19_alignment.imaging.labels.sync_imaging_behavior`
    result and ``log`` the behavior log (or an :class:`IterationClock`). Each
    acquisition gets its own :func:`fit_clock` line through its packets
    (:func:`fit_frame_times`), which places *all* of its frames -- including
    the leading/trailing stretches without I2C packets -- on the behavior
    clock (seconds since ViRMEn session start).

    The defaults suit the DataJoint path: quality checks warn and packets the
    log doesn't hold are skipped. Pass ``strict=True, on_unmatched="raise"``
    for the converter's checks.

    Returns ``(timestamps, slope, offset, residual_std)`` with
    ``behavior_time = slope * imaging_time + offset`` and the scatter of the
    fitted packets in seconds. With several acquisitions or ViRMEn runs,
    ``slope``, ``offset`` and ``residual_std`` are arrays with one entry per
    (acquisition, run) that could be fit, in that order, and each frame's
    timestamp is on its run's elapsed clock (see :func:`fit_frame_times`).
    """
    frame_time, frame_acquisition, packets = _sync_frames_and_packets(sync)
    found = fit_frame_times(
        frame_time,
        frame_acquisition,
        packets,
        _clock(log),
        strict=strict,
        on_unmatched=on_unmatched,
    )
    fits = list(found.fits.values())
    slope = np.array([1 / fit.slope for fit in fits])
    offset = np.array([-fit.intercept / fit.slope for fit in fits])
    residual = np.array([fit.kept_std_ms / 1e3 / fit.slope for fit in fits])
    if len(fits) == 1:
        return found.times, float(slope[0]), float(offset[0]), float(residual[0])
    return found.times, slope, offset, residual

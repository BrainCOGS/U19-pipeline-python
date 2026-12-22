"""The behavior log's iteration times, keyed by (block, trial).

ViRMEn stamps every iteration with ``vr.timeElapsed`` and logs it per trial as
``log.block(b).trial(t).time`` (seconds since the trial's ``start``, which is
itself on ViRMEn's elapsed clock). An I2C packet ``(block, trial, iteration)``
therefore happened at ``start + time[iteration - 1]`` on that clock.

The log can come from scipy (``loadmat(..., squeeze_me=True,
struct_as_record=False)``: structs are objects with attributes) or from the NWB
converter's decoder (structs are dicts). Both work here.
"""

from collections.abc import Mapping

import numpy as np

from u19_alignment._util import _as_list


def _get(struct, name, default=None):
    """A field of a MATLAB struct as scipy (attributes) or the converter (dicts) gives it."""
    if isinstance(struct, Mapping):
        return struct.get(name, default)
    return getattr(struct, name, default)


def _start_and_times(trial):
    start = float(np.asarray(_get(trial, "start"), dtype="float64").item())
    times = np.asarray(_get(trial, "time"), dtype="float64").ravel()
    return start, times


def _saved_iterations(log):
    """How many iterations of the trial in progress were saved, and the trial, or (0, None)."""
    trial = _get(log, "currentTrial")
    count = _get(log, "currentIt")
    if trial is None or count is None or np.size(count) != 1:
        return 0, None
    if _get(trial, "start") is None or _get(trial, "time") is None:
        return 0, None
    count = int(np.asarray(count).item())
    return (count, trial) if count > 0 else (0, None)


def _block_runs(trials, trials_per_block, in_progress=None):
    """Each block's ViRMEn clock run: a new run starts where the elapsed clock goes back.

    The trial in progress counts as its block's last trial, so a restart into a
    block that holds only that trial still starts a new run.
    """
    runs, run, previous_end = [], 1, None
    for block, n_trials in enumerate(trials_per_block, start=1):
        if in_progress is not None and in_progress[0] == block:
            n_trials = in_progress[1]
        if n_trials:
            first_start, first_times = trials[(block, 1)]
            last_start, last_times = trials[(block, n_trials)]
            begin = first_start + (first_times[0] if first_times.size else 0.0)
            if previous_end is not None and begin < previous_end:
                run += 1
            end = last_start + (last_times[-1] if last_times.size else 0.0)
            previous_end = end
        runs.append(run)
    return runs


class IterationClock(Mapping):
    """``(block, trial) -> (start, iteration times)`` on ViRMEn's elapsed clock.

    Block and trial numbers are 1-based, as in the I2C packets. The trial that
    was running when the log was saved (``log.currentTrial``, with
    ``log.currentIt`` iterations saved) is included under the block and trial
    number it would have had (:attr:`in_progress`), with only its saved
    iterations: its packets are real iterations and anchor the clock fit, even
    though the trial itself is not in the log's trial list.

    :attr:`trials_per_block` counts the saved trials of each block, without
    the trial in progress.

    :attr:`block_runs` gives each block's ViRMEn clock run (1-based). The
    elapsed clock restarts when ViRMEn is restarted within one log (block 3 of
    m73 2023-06-18 starts at 0.49 s); a block whose first trial starts before
    the previous block's last iteration begins a new run. Times of different
    runs are on different clocks, so each run needs its own fit.
    """

    def __init__(self, trials, trials_per_block, in_progress=None, block_runs=None):
        self._trials = dict(trials)
        self.trials_per_block = list(trials_per_block)
        self.in_progress = in_progress
        self.block_runs = (
            list(block_runs)
            if block_runs is not None
            else [1] * len(self.trials_per_block)
        )

    def run(self, block):
        """The ViRMEn clock run of a block (0 if the log has no such block)."""
        return self.block_runs[block - 1] if 1 <= block <= len(self.block_runs) else 0

    @classmethod
    def from_log(cls, log):
        """Build from a behavior ``log`` struct (scipy object or converter dict)."""
        blocks = _as_list(_get(log, "block"))
        trials, trials_per_block = {}, []
        for block_number, block in enumerate(blocks, start=1):
            block_trials = _as_list(_get(block, "trial"))
            trials_per_block.append(len(block_trials))
            for trial_number, trial in enumerate(block_trials, start=1):
                trials[(block_number, trial_number)] = _start_and_times(trial)
        in_progress = None
        count, current = _saved_iterations(log)
        if count and blocks:
            in_progress = (len(blocks), trials_per_block[-1] + 1)
            start, times = _start_and_times(current)
            trials[in_progress] = (start, times[:count])
        return cls(
            trials,
            trials_per_block,
            in_progress,
            _block_runs(trials, trials_per_block, in_progress),
        )

    def __getitem__(self, key):
        return self._trials[key]

    def __iter__(self):
        return iter(self._trials)

    def __len__(self):
        return len(self._trials)

    def __repr__(self):
        return (
            f"IterationClock({len(self._trials)} trials, "
            f"trials_per_block={self.trials_per_block}, in_progress={self.in_progress})"
        )


def iteration_clock(log):
    """Each trial's elapsed-clock start and iteration times, including the trial in progress.

    Shorthand for :meth:`IterationClock.from_log`.
    """
    return IterationClock.from_log(log)

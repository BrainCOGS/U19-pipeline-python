"""IterationClock from scipy-style logs, the trial in progress and ViRMEn clock restarts."""

from types import SimpleNamespace

import numpy as np
import pytest
from u19_alignment.behavior import IterationClock


def _trial(start, n=4, dt=0.5):
    return SimpleNamespace(start=start, time=np.arange(n) * dt)


def _log(*blocks, **extra):
    blocks = [SimpleNamespace(trial=list(trials)) for trials in blocks]
    return SimpleNamespace(block=blocks if len(blocks) > 1 else blocks[0], **extra)


def test_scipy_log_with_one_block_and_one_trial():
    """squeeze_me collapses one-element struct arrays and one-element times."""
    log = SimpleNamespace(
        block=SimpleNamespace(trial=SimpleNamespace(start=3.0, time=0.0))
    )
    clock = IterationClock.from_log(log)
    assert dict(clock) == {(1, 1): (3.0, pytest.approx(np.array([0.0])))}
    assert clock.trials_per_block == [1]
    assert clock.in_progress is None


def test_scipy_log_includes_the_trial_in_progress():
    current = SimpleNamespace(start=30.0, time=np.r_[0.0, 0.25, 0.0, 0.0])
    log = _log([_trial(0.0), _trial(5.0)], currentTrial=current, currentIt=2)
    clock = IterationClock.from_log(log)
    assert clock.in_progress == (1, 3)
    start, times = clock[(1, 3)]
    assert start == 30.0
    np.testing.assert_array_equal(times, [0.0, 0.25])
    assert clock.trials_per_block == [2]


@pytest.mark.parametrize("count", [0, np.array([])])
def test_no_trial_in_progress_when_nothing_was_saved(count):
    log = _log([_trial(0.0)], currentTrial=_trial(9.0), currentIt=count)
    assert IterationClock.from_log(log).in_progress is None


def test_one_clock_run_when_the_elapsed_clock_keeps_going():
    log = _log([_trial(0.0), _trial(5.0)], [_trial(10.0)], [_trial(20.0)])
    assert IterationClock.from_log(log).block_runs == [1, 1, 1]


def test_a_restarted_elapsed_clock_starts_a_new_run():
    """m73 2023-06-18: block 3's trial.start restarts at 0.49 s."""
    log = _log([_trial(0.0), _trial(5.0)], [_trial(10.0)], [_trial(0.49), _trial(4.0)])
    clock = IterationClock.from_log(log)
    assert clock.block_runs == [1, 1, 2]
    assert clock.run(3) == 2
    assert clock.run(4) == 0


def test_an_empty_block_keeps_the_run_of_the_one_before():
    log = _log([_trial(10.0)], [], [_trial(1.0)])
    assert IterationClock.from_log(log).block_runs == [1, 1, 2]


def test_a_restart_into_a_block_holding_only_the_trial_in_progress_starts_a_new_run():
    """ViRMEn restarted, then stopped during the new block's first trial: that block has
    no saved trial, only log.currentTrial, whose clock starts again near 0 s."""
    log = _log(
        [_trial(100.0), _trial(105.0)],
        [],
        currentTrial=_trial(0.3, n=10),
        currentIt=5,
    )
    clock = IterationClock.from_log(log)
    assert clock.in_progress == (2, 1)
    assert clock.block_runs == [1, 2]


def test_the_trial_in_progress_extends_its_block_for_the_next_run_check():
    """The in-progress trial is the block's last; it can't start a run of its own."""
    log = _log([_trial(0.0), _trial(5.0)], currentTrial=_trial(10.0), currentIt=3)
    assert IterationClock.from_log(log).block_runs == [1]

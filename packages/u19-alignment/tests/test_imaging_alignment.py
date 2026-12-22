"""Tying ScanImage time to ViRMEn's elapsed clock from the I2C packets.

Ported from tank-lab-to-nwb tests/test_alignment.py (61aab99): the clock fit,
the iteration lookup and the per-frame labels. The NWB-specific tests (time
zero shift, the in-progress series) stay in the converter. Logs here are dicts
shaped like the converter's decoded logs (MATLAB scalars as 1x1 arrays,
``time`` as a column); test_behavior.py covers scipy-style logs.
"""

from types import SimpleNamespace

import numpy as np
import pytest
from u19_alignment.behavior import iteration_clock
from u19_alignment.imaging.clock import (
    AlignmentError,
    fit_clock,
    match_packets,
)
from u19_alignment.imaging.labels import frame_labels


def scalar(value, dtype="float64"):
    return np.array([[value]], dtype=dtype)


def make_trial(start=1.0, n_frames=3, n_iti=2):
    n_time = n_frames + n_iti
    return dict(
        start=scalar(start, "float32"),
        time=(np.arange(n_time, dtype="float32") * 0.5).reshape(-1, 1),
    )


def make_log(blocks, **extra):
    log = dict(block=blocks, currentTrial=make_trial(), currentIt=scalar(3))
    log.update(extra)
    return log


def _packets(block, trial, iteration, timestamp=None):
    block, trial, iteration = (
        np.asarray(v, dtype="int64") for v in (block, trial, iteration)
    )
    return dict(
        block=block,
        trial=trial,
        iteration=iteration,
        timestamp=np.zeros(block.size)
        if timestamp is None
        else np.asarray(timestamp, dtype="float64"),
        frame_index=np.zeros(block.size, dtype="int64"),
    )


def _line(n=2000, slope=1 - 5e-6, intercept=11.0):
    elapsed = np.arange(n) * 0.012
    return slope * elapsed + intercept, elapsed, np.arange(n) % 500 + 2


def test_fit_recovers_an_exact_line():
    times, elapsed, iterations = _line()
    fit = fit_clock(times, elapsed, iterations)
    assert fit.slope == pytest.approx(1 - 5e-6, abs=1e-12)
    assert fit.intercept == pytest.approx(11.0, abs=1e-9)
    assert fit.n_packets == 2000
    assert fit.n_rejected == 0
    assert abs(fit.residual_ms["p99"]) < 1e-6
    assert fit.qc_failures == ()


def test_late_packets_are_rejected_and_do_not_move_the_fit():
    times, elapsed, iterations = _line()
    times = times.copy()
    late = np.arange(50, 2000, 100)
    times[late] += 0.3
    fit = fit_clock(times, elapsed, iterations)
    assert fit.n_rejected == late.size
    assert fit.slope == pytest.approx(1 - 5e-6, abs=1e-10)
    assert fit.intercept == pytest.approx(11.0, abs=1e-7)
    assert fit.residual_ms["max"] == pytest.approx(300.0, abs=0.01)


def test_first_iterations_of_a_trial_are_not_fit():
    times, elapsed, iterations = _line()
    iterations = iterations.copy()
    iterations[::100] = 1
    times = times.copy()
    times[iterations == 1] += 0.008  # below the rejection limit, but known to be late
    fit = fit_clock(times, elapsed, iterations)
    assert fit.intercept == pytest.approx(11.0, abs=1e-7)
    assert fit.n_first_iteration == 20


@pytest.mark.parametrize("n", [0, 1, 50])
def test_too_few_packets_is_an_error(n):
    times, elapsed, iterations = _line(n)
    with pytest.raises(AlignmentError, match="packets"):
        fit_clock(times, elapsed, iterations)


def test_clocks_that_run_at_different_rates_are_an_error():
    times, elapsed, iterations = _line(slope=1.01)
    with pytest.raises(AlignmentError, match="ppm"):
        fit_clock(times, elapsed, iterations)


def test_a_step_in_the_clock_is_an_error():
    times, elapsed, iterations = _line()
    times = times.copy()
    times[1000:] += 0.05
    with pytest.raises(AlignmentError):
        fit_clock(times, elapsed, iterations)


def test_noise_within_the_limits_is_accepted_and_reported():
    times, elapsed, iterations = _line()
    jitter = np.random.default_rng(0).uniform(-0.002, 0.002, times.size)
    fit = fit_clock(times + jitter, elapsed, iterations)
    assert 1.5 < fit.residual_ms["p99"] < 2.5
    assert -2.5 < fit.residual_ms["p1"] < -1.5


def test_a_mapped_time_inverts_the_line():
    times, elapsed, iterations = _line()
    fit = fit_clock(times, elapsed, iterations)
    np.testing.assert_allclose(fit.to_elapsed(times), elapsed, atol=1e-8)


def _two_trials_log(**extra):
    first = make_trial(start=10.0, n_frames=3, n_iti=2)
    second = make_trial(start=20.0, n_frames=2, n_iti=1)
    return make_log([dict(trial=[first, second])], **extra)


def _in_progress(start=30.0, n=2, allocated=6):
    time = np.zeros((allocated, 1))
    time[:n, 0] = np.arange(n) * 0.25
    return dict(currentIt=scalar(n), currentTrial=dict(start=scalar(start), time=time))


def test_iteration_clock_looks_up_logged_iterations():
    clock = iteration_clock(_two_trials_log())
    elapsed = match_packets(_packets([1, 1, 1], [1, 1, 2], [1, 5, 3]), clock)
    assert elapsed.tolist() == [10.0, 12.0, 21.0]


def test_iteration_clock_includes_the_trial_in_progress():
    clock = iteration_clock(_two_trials_log(**_in_progress()))
    assert match_packets(_packets([1], [3], [2]), clock).tolist() == [30.25]
    assert clock.in_progress == (1, 3)
    assert clock.trials_per_block == [2]


def test_an_iteration_past_the_saved_count_of_the_trial_in_progress_is_unmatched():
    clock = iteration_clock(_two_trials_log(**_in_progress()))
    with pytest.raises(AlignmentError, match=r"block 1, trial 3, iteration 3"):
        match_packets(_packets([1], [3], [3]), clock)


@pytest.mark.parametrize(
    ("block", "trial", "iteration"),
    [(1, 1, 0), (1, 1, 6), (1, 9, 1), (2, 1, 1), (0, 0, 0)],
)
def test_packets_the_log_does_not_hold_are_errors(block, trial, iteration):
    with pytest.raises(AlignmentError, match="wrong log"):
        match_packets(
            _packets([block], [trial], [iteration]), iteration_clock(_two_trials_log())
        )


def test_a_log_with_no_trial_in_progress():
    clock = iteration_clock(
        _two_trials_log(
            currentIt=scalar(0),
            currentTrial=dict(start=scalar(30.0), time=np.zeros((4, 1))),
        )
    )
    with pytest.raises(AlignmentError):
        match_packets(_packets([1], [3], [1]), clock)


def test_no_trial_in_progress_when_the_log_has_no_such_fields():
    log = _two_trials_log()
    del log["currentIt"], log["currentTrial"]
    clock = iteration_clock(log)
    assert (1, 3) not in clock
    assert clock.in_progress is None


def test_packets_out_of_order_are_an_error():
    clock = iteration_clock(_two_trials_log())
    with pytest.raises(AlignmentError, match="order"):
        match_packets(_packets([1, 1], [2, 1], [1, 1]), clock)


def _acquisition_with(n_frames, frame_index, block, trial, iteration):
    packets = _packets(block, trial, iteration)
    packets["frame_index"] = np.asarray(frame_index, dtype="int64")
    return SimpleNamespace(
        frames=dict(frame_number=np.arange(1, n_frames + 1)), packets=packets
    )


def test_labels_take_the_first_packet_of_a_frame():
    acquisition = _acquisition_with(3, [1, 1, 2], [1, 1, 1], [1, 1, 1], [5, 7, 9])
    assert frame_labels(acquisition, [5])["iteration"].tolist() == [0, 5, 9]


def test_labels_repeat_across_interior_gaps_only():
    acquisition = _acquisition_with(7, [1, 4], [1, 1], [1, 2], [3, 8])
    labels = frame_labels(acquisition, [5])
    assert labels["iteration"].tolist() == [0, 3, 3, 3, 8, 0, 0]
    assert labels["trial"].tolist() == [0, 1, 1, 1, 2, 0, 0]
    assert labels["block"].tolist() == [0, 1, 1, 1, 1, 0, 0]


def test_labels_clear_the_trial_missing_from_the_log():
    acquisition = _acquisition_with(4, [0, 1, 2], [1, 1, 1], [5, 6, 6], [9, 1, 3])
    labels = frame_labels(acquisition, [5])
    assert labels["trial"].tolist() == [5, 0, 0, 0]
    assert labels["iteration"].tolist() == [9, 0, 0, 0]
    assert labels["block"].tolist() == [1, 0, 0, 0]
    assert labels["aborted"] == [(1, 6)]


def test_labels_refuse_trials_far_past_the_log():
    with pytest.raises(AlignmentError, match="only 5 trials"):
        frame_labels(_acquisition_with(2, [0], [1], [7], [1]), [5])


def test_labels_with_no_packets_are_all_zero():
    acquisition = _acquisition_with(3, [], [], [], [])
    assert frame_labels(acquisition, [5])["block"].tolist() == [0, 0, 0]


def test_labels_keep_each_block():
    acquisition = _acquisition_with(3, [0, 2], [1, 2], [5, 1], [9, 1])
    labels = frame_labels(acquisition, [5, 4])
    assert labels["block"].tolist() == [1, 1, 2]
    assert labels["trial"].tolist() == [5, 5, 1]


def _imaged(frame_times, trials, start_offset=0.0):
    """An acquisition with one packet per frame, from trials given as (block, trial, iteration times since trial start, start).

    Packets go to each frame whose time falls in a trial's logged span, carrying the iteration that frame lands on.
    """
    frame_times = np.asarray(frame_times, dtype="float64")
    rows = []
    for block, trial, times, start in trials:
        times = np.asarray(times, dtype="float64")
        for index, t in enumerate(frame_times):
            elapsed = t - start_offset - start
            if times[0] <= elapsed <= times[-1]:
                rows.append(
                    (
                        index,
                        t,
                        block,
                        trial,
                        int(np.searchsorted(times, elapsed, side="right")),
                    )
                )
    frame_index, timestamp, block, trial, iteration = (
        np.asarray(column) for column in zip(*rows, strict=True)
    )
    packets = _packets(block, trial, iteration, timestamp)
    packets["frame_index"] = frame_index.astype("int64")
    frames = dict(
        frame_number=np.arange(1, frame_times.size + 1), timestamp=frame_times
    )
    clock = {
        (b, t): (start, np.asarray(times, dtype="float64"))
        for b, t, times, start in trials
    }
    return SimpleNamespace(frames=frames, packets=packets), clock


_TRIAL = np.arange(0, 1.0, 0.05)  # 20 iterations over 0.95 s


def test_a_trial_imaging_stopped_during_gets_no_labels():
    acquisition, clock = _imaged(
        np.arange(0, 2.5, 0.1), [(1, 1, _TRIAL, 0.2), (1, 2, _TRIAL, 2.0)]
    )
    labels = frame_labels(acquisition, [2], clock)
    assert labels["partly_imaged"] == [(1, 2)]
    assert set(labels["trial"].tolist()) == {0, 1}
    assert not labels["iteration"][labels["trial"] == 0][-5:].any()


def test_a_trial_imaging_started_during_gets_no_labels():
    acquisition, clock = _imaged(
        np.arange(0.5, 3.0, 0.1), [(1, 1, _TRIAL, 0.0), (1, 2, _TRIAL, 1.5)]
    )
    labels = frame_labels(acquisition, [2], clock)
    assert labels["partly_imaged"] == [(1, 1)]
    assert set(labels["trial"].tolist()) == {0, 2}


def test_fully_imaged_trials_keep_their_labels():
    acquisition, clock = _imaged(
        np.arange(0, 3.0, 0.1), [(1, 1, _TRIAL, 0.2), (1, 2, _TRIAL, 1.5)]
    )
    with_rule = frame_labels(acquisition, [2], clock)
    without = frame_labels(acquisition, [2])
    assert with_rule["partly_imaged"] == []
    for name in ("block", "trial", "iteration"):
        assert with_rule[name].tolist() == without[name].tolist()


def test_a_trial_ending_within_a_frame_of_the_last_frame_counts_as_imaged():
    acquisition, clock = _imaged(np.arange(0, 1.2, 0.1), [(1, 1, _TRIAL, 0.2)])
    assert frame_labels(acquisition, [1], clock)["partly_imaged"] == []


def test_a_trial_with_no_iteration_times_counts_as_imaged():
    acquisition, clock = _imaged(
        np.arange(0, 2.5, 0.1), [(1, 1, _TRIAL, 0.2), (1, 2, _TRIAL, 2.0)]
    )
    clock[(1, 2)] = (2.0, np.empty(0))
    labels = frame_labels(acquisition, [2], clock)
    assert labels["partly_imaged"] == []
    assert 2 in labels["trial"].tolist()

"""The behavior the package took on when the converter's alignment and U19's were unified (C3).

Each test names the difference it pins (D-numbers of the 2026-12-18 design).
"""

import warnings
from types import SimpleNamespace

import numpy as np
import pytest
from u19_alignment.behavior import IterationClock
from u19_alignment.imaging.clock import (
    AlignmentError,
    AlignmentWarning,
    fit_clock,
    fit_frame_times,
    match_packets,
)
from u19_alignment.imaging.labels import (
    FramePackets,
    frame_labels,
    frame_spans,
    trial_fully_imaged,
)

RNG = np.random.default_rng(1)


def _session(n=20000, slope=1 + 6e-6, intercept=11.0):
    elapsed = np.cumsum(np.random.default_rng(2).uniform(0.024, 0.028, n))
    iterations = np.arange(n) % 300 * 2 + 1  # a packet every 2nd iteration
    return slope * elapsed + intercept, elapsed, iterations


# ---- the residual gate (D5, tuned on Mark Ioffe's rig) ---------------------


def test_coarse_packet_stamps_and_stalls_pass_the_gate():
    """ScanImage stamps packets in 10 ms steps on some rigs and ~1 % arrive late.

    The converter's 1st/99th percentile gate failed 31 of 40 such sessions.
    """
    times, elapsed, iterations = _session()
    times = np.ceil(times / 0.010) * 0.010  # stamped on the next 10 ms tick
    stalled = RNG.choice(times.size, 230, replace=False)
    times[stalled] += RNG.uniform(0.012, 1.0, stalled.size)
    fit = fit_clock(times, elapsed, iterations)
    assert abs(fit.slope - 1 - 6e-6) * 1e6 < 1
    assert fit.residual_ms["p99"] > 10  # the old gate's statistic
    assert fit.qc_failures == ()


def test_packets_before_the_line_are_an_error():
    """Packets are never early, so 3 % of them 15 ms early means the line is wrong."""
    times, elapsed, iterations = _session()
    early = RNG.choice(times.size, 600, replace=False)
    times[early] -= 0.015
    with pytest.raises(AlignmentError, match="from the line"):
        fit_clock(times, elapsed, iterations)


def test_a_wrong_log_whose_iterations_all_exist_is_an_error():
    times, elapsed, iterations = _session()
    trials = np.arange(times.size) // 300
    shuffled = RNG.permutation(trials.max() + 1)
    wrong = elapsed - trials * 300 * 0.026 + shuffled[trials] * 300 * 0.026
    with pytest.raises(AlignmentError):
        fit_clock(times, wrong, iterations)


def test_lenient_fit_warns_and_reports_what_failed():
    times, elapsed, iterations = _session(slope=1.01)
    with pytest.warns(AlignmentWarning, match="ppm"):
        fit = fit_clock(times, elapsed, iterations, strict=False)
    assert fit.slope == pytest.approx(1.01)
    assert any("ppm" in failure for failure in fit.qc_failures)


def test_lenient_fit_accepts_few_packets_but_not_fewer_than_two():
    times, elapsed, iterations = _session(n=10)
    with pytest.warns(AlignmentWarning, match="too few"):
        fit = fit_clock(times, elapsed, iterations, strict=False)
    assert fit.slope == pytest.approx(1 + 6e-6)
    with pytest.raises(AlignmentError, match="Not enough synchronized frames"):
        fit_clock(times[:1], elapsed[:1], iterations[:1] + 1, strict=False)


# ---- unmatched packets (D6) -----------------------------------------------


def _clock():
    return IterationClock(
        {(1, 1): (10.0, np.arange(5) * 0.5), (1, 2): (20.0, np.arange(3) * 0.5)}, [2]
    )


def test_skip_gives_unmatched_packets_nan():
    packets = dict(block=np.array([1, 0, 1, 1]), trial=np.array([1, 0, 9, 2]),
                   iteration=np.array([2, 0, 1, 3]))  # fmt: skip
    elapsed = match_packets(packets, _clock(), on_unmatched="skip")
    np.testing.assert_array_equal(elapsed, [10.5, np.nan, np.nan, 21.0])


def test_skip_only_warns_about_packets_out_of_order():
    packets = dict(
        block=np.array([1, 1]), trial=np.array([2, 1]), iteration=np.array([1, 1])
    )
    with pytest.warns(AlignmentWarning, match="order"):
        match_packets(packets, _clock(), on_unmatched="skip")


def test_on_unmatched_must_be_raise_or_skip():
    with pytest.raises(ValueError, match="on_unmatched"):
        match_packets(
            dict(block=[], trial=[], iteration=[]), _clock(), on_unmatched="nan"
        )


# ---- one fit per acquisition (D8) and per ViRMEn run ---------------------


def _packets_for(clock, keys, intercept, slope=1 + 6e-6):
    """One packet per frame, for the (block, trial, iteration) given per frame (None: no packet)."""
    rows = []
    for index, key in enumerate(keys):
        if key is None:
            continue
        block, trial, iteration = key
        start, times = clock[(block, trial)]
        rows.append((index, slope * (start + times[iteration - 1]) + intercept, *key))
    columns = list(zip(*rows, strict=True))
    names = ("frame_index", "timestamp", "block", "trial", "iteration")
    return {
        name: np.asarray(column) for name, column in zip(names, columns, strict=True)
    }


def _clock_of(blocks):
    """blocks: list of lists of trial starts; 200 iterations of 10 ms per trial."""
    trials, per_block = {}, []
    for b, starts in enumerate(blocks, start=1):
        per_block.append(len(starts))
        for t, start in enumerate(starts, start=1):
            trials[(b, t)] = (start, np.arange(200) * 0.01)
    return IterationClock(trials, per_block)


def test_each_acquisition_gets_its_own_fit():
    """The ScanImage clock restarts with each acquisition."""
    clock = _clock_of([[0.0, 2.5, 5.0, 7.5]])
    keys = [(1, t, i) for t in (1, 2) for i in range(1, 201)]
    keys += [(1, t, i) for t in (3, 4) for i in range(1, 201)]
    acquisition = np.repeat([1, 2], 400)
    first = _packets_for(clock, keys[:400], intercept=3.0)
    second = _packets_for(clock, keys[400:], intercept=-4.0)
    second["frame_index"] = second["frame_index"] + 400
    packets = {k: np.concatenate([first[k], second[k]]) for k in first}
    frame_time = packets["timestamp"].copy()
    found = fit_frame_times(frame_time, acquisition, packets, clock)
    assert list(found.fits) == [(1, 1), (2, 1)]
    assert found.fits[(1, 1)].intercept == pytest.approx(3.0)
    assert found.fits[(2, 1)].intercept == pytest.approx(-4.0)
    expected = [clock[k[:2]][0] + clock[k[:2]][1][k[2] - 1] for k in keys]
    np.testing.assert_allclose(found.times, expected, atol=1e-9)


def test_a_virmen_restart_gets_its_own_fit():
    """m73 2023-06-18: one line across the restart gave 559,152 ppm."""
    clock = _clock_of([[0.0, 2.5], [5.0], [0.5, 3.0]])
    assert clock.block_runs == [1, 1, 1]  # built by hand: no detection here
    clock.block_runs = [1, 1, 2]
    keys = [
        (b, t, i)
        for b, t in ((1, 1), (1, 2), (2, 1), (3, 1), (3, 2))
        for i in range(1, 201)
    ]
    run_offset = {
        1: 0.0,
        2: 100.0,
    }  # where run 2's elapsed zero falls on the ScanImage clock
    rows = []
    for index, (b, t, i) in enumerate(keys):
        start, times = clock[(b, t)]
        rows.append((index, run_offset[clock.run(b)] + start + times[i - 1], b, t, i))
    names = ("frame_index", "timestamp", "block", "trial", "iteration")
    packets = {
        n: np.asarray(c) for n, c in zip(names, zip(*rows, strict=True), strict=True)
    }
    found = fit_frame_times(packets["timestamp"], np.ones(len(keys)), packets, clock)
    assert list(found.fits) == [(1, 1), (1, 2)]
    for fit in found.fits.values():
        assert fit.slope == pytest.approx(1, abs=1e-9)
    assert found.run.tolist() == [1] * 600 + [2] * 400
    expected = [clock[(b, t)][0] + clock[(b, t)][1][i - 1] for b, t, i in keys]
    np.testing.assert_allclose(found.times, expected, atol=1e-9)


def test_an_acquisition_without_packets():
    clock = _clock_of([[0.0, 2.5]])
    keys = [(1, t, i) for t in (1, 2) for i in range(1, 201)]
    packets = _packets_for(clock, keys, intercept=0.0)
    frame_time = np.r_[packets["timestamp"], 100 + np.arange(50) * 0.03]
    acquisition = np.r_[np.ones(400), np.full(50, 2)]
    with pytest.raises(AlignmentError, match="acquisition 2"):
        fit_frame_times(frame_time, acquisition, packets, clock)
    with pytest.warns(AlignmentWarning, match="acquisition 2"):
        found = fit_frame_times(frame_time, acquisition, packets, clock, strict=False)
    assert np.isnan(found.times[400:]).all()
    assert np.isfinite(found.times[:400]).all()
    assert found.run[400:].tolist() == [0] * 50


# ---- labels: acquisitions (D8, D9), aborted trials (D12), packet step ----


def test_forward_fill_stops_at_an_acquisition_boundary():
    packets = dict(frame_index=np.array([0, 2, 6]), timestamp=np.zeros(3),
                   block=np.array([1, 1, 1]), trial=np.array([1, 1, 2]),
                   iteration=np.array([1, 3, 1]))  # fmt: skip
    frames = dict(
        frame_number=np.arange(1, 8), acquisition_number=np.array([1] * 4 + [2] * 3)
    )
    labels = frame_labels(FramePackets(frames, packets), [2])
    assert labels["trial"].tolist() == [1, 1, 1, 1, 0, 0, 2]
    without = frame_labels(
        FramePackets(dict(frame_number=frames["frame_number"]), packets), [2]
    )
    assert without["trial"].tolist() == [1, 1, 1, 1, 1, 1, 2]


def test_a_span_over_two_acquisitions_is_not_fully_imaged():
    """D9, as MATLAB: every frame of the span counts, not only frames with a packet."""
    iteration_times = np.arange(10) * 0.1
    frame_times = np.arange(20) * 0.1
    packet_times = np.full(20, np.nan)
    packet_times[:10] = frame_times[:10]
    packet_iterations = np.r_[np.arange(1, 11), np.zeros(10, dtype=int)]
    acquisition = np.r_[np.ones(15, dtype=int), np.full(5, 2)]
    span = np.arange(
        0, 17
    )  # labelled from frame 0 to 16; packets only in acquisition 1
    args = (iteration_times, span, frame_times, packet_times, packet_iterations, 0.1)
    assert trial_fully_imaged(*args)
    assert not trial_fully_imaged(*args, acquisition)


def test_the_aborted_trial_is_cleared_per_contiguous_run_of_its_block():
    """D12, as MATLAB: each run of a block is checked on its own."""
    packets = dict(frame_index=np.arange(5), timestamp=np.zeros(5),
                   block=np.array([1, 1, 2, 1, 1]), trial=np.array([2, 3, 1, 1, 2]),
                   iteration=np.ones(5, dtype=int))  # fmt: skip
    labels = frame_labels(
        FramePackets(dict(frame_number=np.arange(5)), packets), [2, 1]
    )
    assert labels["trial"].tolist() == [2, 0, 1, 1, 2]
    assert labels["aborted"] == [(1, 3)]


def test_packets_every_second_iteration():
    """Mark Ioffe's rig sends a packet every 2nd iteration."""
    iterations = np.r_[1:21:2]
    packets = dict(frame_index=np.arange(10), timestamp=np.arange(10) * 0.02,
                   block=np.ones(10, dtype=int), trial=np.ones(10, dtype=int),
                   iteration=iterations)  # fmt: skip
    clock = IterationClock({(1, 1): (0.0, np.arange(20) * 0.01)}, [1])
    frames = dict(
        frame_number=np.arange(1, 13), timestamp=np.r_[-0.02, np.arange(11) * 0.02]
    )
    packets["frame_index"] = packets["frame_index"] + 1
    labels = frame_labels(FramePackets(frames, packets), [1], clock)
    assert labels["partly_imaged"] == []
    assert labels["iteration"].tolist() == [0, *iterations, 0]
    _, trial_span, iter_span = frame_spans(
        labels["block"], labels["trial"], labels["iteration"], [1]
    )
    np.testing.assert_array_equal(trial_span[0], [2, 11])
    # iteration 2k (no packet) shares the frame of iteration 2k-1
    np.testing.assert_array_equal(iter_span[0][1], iter_span[0][0])
    assert iter_span[0].shape == (19, 2)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", AlignmentWarning)
        found = fit_frame_times(
            frames["timestamp"], np.ones(12), packets, clock, strict=False
        )
    np.testing.assert_allclose(found.times[1:-1], (iterations - 1) * 0.01, atol=1e-12)


def test_labels_without_a_log_keep_every_trial():
    packets = dict(frame_index=np.arange(3), timestamp=np.zeros(3), block=np.ones(3, dtype=int),
                   trial=np.array([1, 2, 9]), iteration=np.ones(3, dtype=int))  # fmt: skip
    labels = frame_labels(
        SimpleNamespace(frames=dict(frame_number=np.arange(3)), packets=packets), None
    )
    assert labels["trial"].tolist() == [1, 2, 9]
    assert labels["aborted"] == []

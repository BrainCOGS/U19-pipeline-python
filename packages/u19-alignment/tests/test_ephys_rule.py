"""The lab's synchronization rule: each iteration at its own pulse, spikes at their sample, on the recording's clock.

Written before the converter moved to this rule (it used to fit a line to ViRMEn's clock). See docs/ephys-timing.md.
"""

import numpy as np
import pytest
from synthetic_ephys import IMEC_RATE, NIDQ_RATE, iteration_schedule, sync_word
from u19_alignment.ephys import pulses as ps
from u19_alignment.ephys.clock import (
    EphysClock,
    behavior_timestamps,
    identity_sync,
    iteration_edges,
    iteration_times,
    probe_sync,
)


def _behavior_time(trials):
    out = np.empty(len(trials), dtype=object)
    for i, (_, times) in enumerate(trials):
        out[i] = times.reshape(-1, 1)
    return out


def _pipeline(word, trials):
    trial_line, iteration_line = ps.pipeline_lines(
        word, "nidq", NIDQ_RATE, word.size / NIDQ_RATE
    )
    result = ps.pipeline_sync(
        trial_line, iteration_line, NIDQ_RATE, _behavior_time(trials)
    )
    return result, iteration_edges(
        result.iteration_idx_vector, trial_line, iteration_line, result.mode, NIDQ_RATE
    )


def test_each_iteration_takes_its_own_pulse():
    trials = iteration_schedule(n_trials=8)
    word, _ = sync_word(trials, n_samples=int(NIDQ_RATE * 60))
    result, edges = _pipeline(word, trials)
    times = iteration_times(
        result.iteration_idx_vector, edges, NIDQ_RATE, "pipeline_index"
    )
    for got, index in zip(times, result.iteration_idx_vector, strict=True):
        assert np.array_equal(got, np.asarray(index) / NIDQ_RATE)
    times = iteration_times(result.iteration_idx_vector, edges, NIDQ_RATE, "edge")
    for got, edge in zip(times, edges, strict=True):
        assert np.array_equal(got, (edge - 0.5) / NIDQ_RATE)


def test_frame_late_pulses_need_no_tolerance():
    """A pulse a display frame late keeps its own time: nothing is fitted, so nothing is rejected."""
    trials = iteration_schedule(n_trials=8, period=0.020)
    rng = np.random.default_rng(1)
    late = {
        (t, i)
        for t, (_, times) in enumerate(trials)
        for i in range(1, times.size)
        if rng.random() < 0.08
    }
    word, truth = sync_word(
        trials, n_samples=int(NIDQ_RATE * 80), late=dict.fromkeys(late, 0.0167 * 0.6)
    )
    result, edges = _pipeline(word, trials)
    assert result.regular_sync_status == 1
    times = iteration_times(result.iteration_idx_vector, edges, NIDQ_RATE, "edge")
    for got, true in zip(times, truth, strict=True):
        assert np.array_equal(got, (true - 0.5) / NIDQ_RATE)
    flat = behavior_timestamps(times, [times_.size for _, times_ in trials])
    assert flat.size == sum(t.size for _, t in trials) and np.all(np.diff(flat) > 0)


def test_unsynced_iterations_are_refused():
    trials = iteration_schedule(n_trials=8)
    word, _ = sync_word(trials, n_samples=int(NIDQ_RATE * 60))
    result, edges = _pipeline(word, trials)
    times = iteration_times(
        result.iteration_idx_vector, edges, NIDQ_RATE, "pipeline_index"
    )
    with pytest.raises(ValueError, match="trial 9"):
        behavior_timestamps(times, [t.size for _, t in trials] + [100])
    counts = [t.size for _, t in trials]
    counts[3] += 1
    with pytest.raises(ValueError, match="trial 4: 1 logged iteration"):
        behavior_timestamps(times, counts)


def _drifting_clock(probe_clock):
    nidq = np.ceil((np.arange(0.3, 3600, 1.0)) * NIDQ_RATE).astype(np.int64)
    probe_seconds = lambda s: (s - 0.03) * (1 - 10.4e-6)  # noqa: E731
    probe = np.ceil(probe_seconds(np.arange(0.3, 3600, 1.0)) * IMEC_RATE).astype(
        np.int64
    )[::30]
    fit = probe_sync(probe, IMEC_RATE, 0, nidq, NIDQ_RATE, 0)
    return EphysClock(
        "nidq",
        NIDQ_RATE,
        probe_clock,
        {"imec0": fit, "nidq": identity_sync()},
        {"imec0": IMEC_RATE},
    ), probe_seconds


def test_meta_rates_is_the_sample_over_imsamprate():
    clock, _ = _drifting_clock("meta_rates")
    samples = np.array([0, 1000, 10_000_000, 100_000_000])
    assert np.array_equal(
        clock.probe_samples_to_session("imec0", samples), samples / IMEC_RATE
    )
    assert np.array_equal(
        clock.probe_samples_to_session("imec0", samples, rate=30000.0),
        samples / 30000.0,
    )


def test_sync_edges_removes_the_drift():
    clock, probe_seconds = _drifting_clock("sync_edges")
    nidq_seconds = np.array([10.0, 1800.0, 3500.0])
    got = clock.probe_samples_to_session(
        "imec0", probe_seconds(nidq_seconds) * IMEC_RATE
    )
    assert np.max(np.abs(got - nidq_seconds)) < 40e-6
    plain, _ = _drifting_clock("meta_rates")
    # Uncorrected, the probe drifts 10.4 ppm, 36 ms over the hour, plus its 30 ms later start.
    assert (
        abs(
            (
                nidq_seconds[-1]
                - plain.probe_samples_to_session(
                    "imec0", [probe_seconds(3500.0) * IMEC_RATE]
                )[0]
            )
            - (0.03 + 3500 * 10.4e-6)
        )
        < 1e-4
    )


def test_unknown_choices_are_refused():
    with pytest.raises(ValueError, match="probe_clock"):
        EphysClock("nidq", NIDQ_RATE, "line_fit", {}, {})
    with pytest.raises(ValueError, match="iteration_time"):
        iteration_times([], [], NIDQ_RATE, "fit")


def test_curated_clusters_iteration_times_are_one_sample_before_the_index():
    """U19's CuratedClustersIteration expands the vectors per sample and takes their transitions, one sample early."""
    trials = iteration_schedule(n_trials=5)
    word, _ = sync_word(trials, n_samples=int(NIDQ_RATE * 40))
    result, _ = _pipeline(word, trials)
    times = ps.curated_clusters_iteration_times(
        result.iteration_idx_vector, NIDQ_RATE, word.size
    )
    flat = np.concatenate([np.asarray(v) for v in result.iteration_idx_vector])
    # Every iteration but the session's first, at its index minus one sample.
    assert np.array_equal(times, (flat[1:] - 1) / NIDQ_RATE)


def _pulse_lines(leads_ms, rate=30303.0, iterations=40, period=0.0167):
    """Trial and iteration lines with one pulse per iteration, the first leading its trial pulse by leads_ms."""
    starts = (
        (np.arange(len(leads_ms)) * (iterations * period + 0.5) + 0.2) * rate
    ).astype(int)
    trial = np.zeros(int(starts[-1] + rate), np.uint8)
    iteration = np.zeros_like(trial)
    pulses, behavior = [], np.empty(len(leads_ms), dtype=object)
    for t, (start, lead) in enumerate(zip(starts, leads_ms, strict=True)):
        trial[start : start + 170] = 1
        rises = (
            start
            - int(lead * rate / 1000)
            + (np.arange(iterations) * period * rate).astype(int)
        )
        for rise in rises:
            iteration[rise : rise + 70] = 1
        pulses.append(rises)
        behavior[t] = (np.arange(iterations) * period).reshape(-1, 1)
    return trial, iteration, rate, behavior, pulses


def test_a_first_pulse_beyond_the_6_ms_window_stays_in_its_trial():
    """Recording 888 has first-iteration pulses 6.20 and 7.42 ms ahead of their trial pulse."""
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0, 7.42, -2.0, 6.2])
    result = ps.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.mode, result.regular_sync_status) == ("pulse_signal", 1)
    for stored, true in zip(result.iteration_idx_vector, pulses, strict=True):
        assert np.array_equal(stored[1:], true[1:] - 1)


def test_the_first_trials_early_pulse_is_kept():
    trial, iteration, rate, behavior, _ = _pulse_lines([7.42, 3.0])
    result = ps.pipeline_sync(trial, iteration, rate, behavior)
    assert result.regular_sync_status == 1
    assert [np.size(v) for v in result.iteration_idx_vector] == [40, 40]


def test_a_first_pulse_10_2_ms_ahead_stays_in_its_trial():
    # d1_785_dual 2026-04-24, trial 199: 10.195 ms, the largest lead seen.
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0, 10.2, 3.0])
    result = ps.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.regular_sync_status, result.fixed_sync_status) == (1, 0)
    assert [len(v) for v in result.iteration_idx_vector] == [len(p) for p in pulses]


def test_a_pulse_too_far_ahead_is_not_moved():
    trial, iteration, rate, behavior, _ = _pulse_lines([3.0, 12.0])
    result = ps.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.regular_sync_status, result.fixed_sync_status) == (0, 0)


def test_a_missing_pulse_is_not_hidden_by_moving_a_boundary():
    trial, iteration, rate, behavior, pulses = _pulse_lines([7.42, 7.42, 3.0])
    gone = pulses[2][5]
    iteration[gone : gone + 70] = 0
    result = ps.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.regular_sync_status, result.fixed_sync_status) == (0, 0)


def test_recording_cut_inside_the_last_trial_keeps_only_the_measured_prefix():
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0] * 6)
    count = 25
    stop = (pulses[-1][count - 1] + pulses[-1][count]) // 2

    result = ps.pipeline_sync(trial[:stop], iteration[:stop], rate, behavior)

    assert (result.mode, result.regular_sync_status, result.fixed_sync_status) == (
        "pulse_signal",
        1,
        0,
    )
    starts = ps.rising_edges(trial) - 1
    np.testing.assert_array_equal(result.trial_idx_vector, starts)
    expected_pulses = [*pulses[:-1], pulses[-1][:count]]
    for start, stored, measured in zip(
        starts, result.iteration_idx_vector, expected_pulses, strict=True
    ):
        np.testing.assert_array_equal(stored, [start, *(measured[1:] - 1)])
    last_borrowed = result.iteration_idx_vector_from_virmen[-1]
    assert len(last_borrowed) == count
    assert last_borrowed[-1] < stop
    measured_edges = iteration_edges(
        result.iteration_idx_vector, trial[:stop], iteration[:stop], result.mode, rate
    )
    timed = iteration_times(result.iteration_idx_vector, measured_edges, rate)
    np.testing.assert_array_equal(measured_edges[-1], expected_pulses[-1])
    assert len(timed[-1]) == count
    with pytest.raises(ValueError, match="iterations"):
        behavior_timestamps(timed, [len(t) for t in behavior])


@pytest.mark.parametrize(
    "case",
    ["earlier_missing", "earlier_extra", "long_tail", "bad_prefix", "missing_first"],
)
def test_last_trial_truncation_does_not_hide_a_pulse_mismatch(case):
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0] * 6)
    count = 25
    stop = (pulses[-1][count - 1] + pulses[-1][count]) // 2
    if case == "long_tail":
        iteration[pulses[-1][count] :] = 0
        stop = len(iteration)
    elif case == "earlier_extra":
        extra = (pulses[2][5] + pulses[2][6]) // 2
        iteration[extra : extra + 70] = 1
    else:
        last_trial = case in ("bad_prefix", "missing_first")
        missing = pulses[-1 if last_trial else 2][0 if case == "missing_first" else 5]
        iteration[missing : missing + 70] = 0

    result = ps.pipeline_sync(trial[:stop], iteration[:stop], rate, behavior)

    assert (result.regular_sync_status, result.fixed_sync_status) == (0, 0)
    assert result.iteration_idx_vector.size == 0


def _jittered_lines(rate=10593.2, n_trials=4, iterations=300, seed=0):
    """Pulses timed like a real rig's: ~5 ms of jitter per frame, and a stalled frame logged one iteration late."""
    rng = np.random.default_rng(seed)
    behavior = np.empty(n_trials, dtype=object)
    pulses, start = [], 2.0
    for t in range(n_trials):
        steps = np.full(iterations, 1 / 60)
        steps[100] = 0.35
        logged = np.concatenate(([0.0], np.cumsum(np.roll(steps, 1)[1:])))
        shown = np.concatenate(([0.0], np.cumsum(steps[:-1])))
        jitter = rng.uniform(-0.005, 0.005, iterations)
        jitter[0] = 0.003
        behavior[t] = logged
        pulses.append(np.round((start + shown + jitter) * rate).astype(int))
        start += shown[-1] + 1.5
    size = pulses[-1][-1] + int(rate)
    trial, iteration = np.zeros(size, dtype=int), np.zeros(size, dtype=int)
    for edges in pulses:
        first = edges[0] - round(0.003 * rate)
        trial[first : first + int(0.005 * rate)] = 1
        for edge in edges:
            iteration[edge : edge + int(0.002 * rate)] = 1
    return trial, iteration, rate, behavior, pulses


@pytest.mark.parametrize("count", [1, 2, 5, 60, 102, 250])
def test_a_cut_last_trial_is_accepted_with_real_frame_jitter(count):
    trial, iteration, rate, behavior, pulses = _jittered_lines()
    stop = pulses[-1][count - 1] + int(0.004 * rate)
    result = ps.pipeline_sync(trial[:stop], iteration[:stop], rate, behavior)
    assert (result.regular_sync_status, result.fixed_sync_status) == (1, 0)
    assert [len(v) for v in result.iteration_idx_vector] == [300, 300, 300, count]


@pytest.mark.parametrize("change", ["missing", "extra", "missing_first"])
def test_a_cut_last_trial_with_a_wrong_pulse_is_refused_under_jitter(change):
    trial, iteration, rate, behavior, pulses = _jittered_lines()
    stop = pulses[-1][249] + int(0.004 * rate)
    edge, width = pulses[-1][0 if change == "missing_first" else 40], int(0.002 * rate)
    if change == "extra":
        middle = (edge + pulses[-1][41]) // 2
        iteration[middle : middle + width] = 1
    else:
        iteration[edge : edge + width] = 0
    result = ps.pipeline_sync(trial[:stop], iteration[:stop], rate, behavior)
    assert (result.regular_sync_status, result.fixed_sync_status) == (0, 0)


def test_complete_pulse_session_keeps_all_iterations():
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0] * 6)

    result = ps.pipeline_sync(trial, iteration, rate, behavior)

    assert (result.regular_sync_status, result.fixed_sync_status) == (1, 0)
    for start, measured, stored in zip(
        ps.rising_edges(trial) - 1, pulses, result.iteration_idx_vector, strict=True
    ):
        np.testing.assert_array_equal(stored, [start, *(measured[1:] - 1)])


def test_missing_final_trial_start_is_a_permanent_sync_failure():
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0] * 6)
    stop = pulses[-1][0] - 1
    with pytest.raises(ps.PermanentBehaviorSyncError, match="Only 5 trial pulses"):
        ps.pipeline_sync(trial[:stop], iteration[:stop], rate, behavior)


def test_missing_multiple_trial_starts_stays_an_unexpected_failure():
    trial, iteration, rate, behavior, pulses = _pulse_lines([3.0] * 6)
    stop = pulses[-2][0] - 1
    with pytest.raises(ValueError, match="Only 4 trial pulses") as error:
        ps.pipeline_sync(trial[:stop], iteration[:stop], rate, behavior)
    assert not isinstance(error.value, ps.PermanentBehaviorSyncError)


def test_each_iteration_is_timed_by_its_own_pulse_by_default():
    """The first iteration too: its own pulse, not the trial pulse the pipeline stores as its index."""
    from u19_alignment.ephys.clock import ITERATION_TIME

    assert ITERATION_TIME == "edge"
    trial, iteration, rate, behavior, pulses = _pulse_lines([4.65, -4.26, 7.42])
    result = ps.pipeline_sync(trial, iteration, rate, behavior)
    edges = iteration_edges(
        result.iteration_idx_vector, trial, iteration, result.mode, rate
    )
    for found, true in zip(edges, pulses, strict=True):
        assert np.array_equal(found, true)
    times = iteration_times(result.iteration_idx_vector, edges, rate)
    for got, true in zip(times, pulses, strict=True):
        assert np.array_equal(got, (true - 0.5) / rate)
    # The pipeline index stays the trial pulse, as BehaviorSync stores it.
    stored = iteration_times(result.iteration_idx_vector, edges, rate, "pipeline_index")
    assert stored[0][0] == result.trial_idx_vector[0] / rate

"""Decode behavior pulse lines and build the U19 trial and iteration vectors."""

from dataclasses import dataclass

import numpy as np


class PermanentBehaviorSyncError(ValueError):
    """The recorded inputs cannot be synchronized by this pipeline."""


@dataclass(frozen=True)
class PipelineSync:
    """What BehaviorSync stores in `sync_data`, plus its status flags and the detection mode."""

    trial_idx_vector: np.ndarray
    iteration_idx_vector: (
        np.ndarray
    )  # object array, one int64 array per trial; empty if both sync paths failed
    trial_idx_vector_from_virmen: np.ndarray
    iteration_idx_vector_from_virmen: np.ndarray
    regular_sync_status: int
    fixed_sync_status: int
    mode: str | None


def digital_line(word, bit):
    """Extract one bit from each int16 sample, as a uint8 TTL line."""
    if not 0 <= bit < 16:
        raise ValueError(f"Digital line {bit} is outside a 16-bit word")
    return ((np.asarray(word) >> bit) & 1).astype(np.uint8)


def pipeline_lines(digital_word, kind, rate, file_time_seconds, channels=None):
    """Decode trial and iteration from a SpikeGLX digital word.

    Explicit channels are (trial bit, iteration bit). The default OneBox
    digital layout assigns the busier of bits 0 and 1 to iteration.
    """
    if kind not in ("nidq", "obx"):
        raise ValueError(f"Unsupported behavior stream {kind!r}")
    word = np.asarray(digital_word)[: int(rate * np.float64(file_time_seconds))]
    if channels is not None or kind == "nidq":
        trial, iteration = (1, 2) if channels is None else channels
        return digital_line(word, trial), digital_line(word, iteration)
    zero, one = digital_line(word, 0), digital_line(word, 1)
    if rising_edges(zero).size > rising_edges(one).size:
        return one, zero
    return zero, one


def rising_edges(line):
    """Return the first high sample at each rising edge."""
    line = np.asarray(line)
    return np.flatnonzero(line[1:] > line[:-1]) + 1


def _objects(arrays):
    """Keep one array per trial, including when all trials have the same length."""
    out = np.empty(len(arrays), dtype=object)
    out[:] = arrays
    return out


def get_idx_trial_start(trial_pulse_signal):
    # The pipeline stores the sample before each transition.
    rises = rising_edges(trial_pulse_signal) - 1
    falls = np.flatnonzero(trial_pulse_signal[1:] < trial_pulse_signal[:-1])
    # Ignore single-sample glitches. Keep the rise even when the file stops
    # before its fall, so the final trial can still be counted.
    rises = np.array(
        [
            sample
            for sample in rises
            if np.mean(trial_pulse_signal[sample + 1 : sample + 10]) >= 0.9
        ],
        dtype=np.int64,
    )
    fall_indices = np.searchsorted(falls, rises)
    ends = np.append(falls, trial_pulse_signal.size - 1)
    return rises, ends[fall_indices]


def get_idx_iter_start_pulsesignal(
    iteration_pulse_signal_trial,
    iteration_pulse_start_signal,
    trial_start_idx,
    samples_before_pulse_start,
    behavior_iterations,
):
    # Get index of iteration starts on a trial based on a pulse start signal

    # Get idx of iteration start during trial (pulse signal after trial start signal)
    iter_samples = np.where(np.diff(iteration_pulse_signal_trial) == 1)
    iter_samples = np.asarray(iter_samples).ravel()
    # First iteration is at trial start, just align first trial start
    iter_samples += samples_before_pulse_start

    iter_start_samples = np.where(np.diff(iteration_pulse_start_signal) == 1)
    iter_start_samples = np.squeeze(iter_start_samples)

    # print('iter_start_samples', iter_start_samples)

    # print('iter_start_samples.size', iter_start_samples.size)
    # print('type(iter_start_samples)', type(iter_start_samples))

    # If we find some kind of pulse at the start of
    if iter_start_samples.size > 0:
        iter_samples = np.insert(iter_samples, 0, trial_start_idx)
    elif iter_samples.size:
        iter_samples[0] = trial_start_idx

    if behavior_iterations < iter_samples.shape[0]:
        iter_samples = iter_samples[:-1]

    return iter_samples


def get_idx_iter_start_counterbit(iteration_pulse_signal_trial, trial_start_idx):
    line = iteration_pulse_signal_trial
    rises = rising_edges(line) - 1 + trial_start_idx
    falls = np.flatnonzero(line[1:] < line[:-1]) + trial_start_idx
    if line.size and line[0] == 0 and rises.size:
        rises[0] = trial_start_idx
    else:
        rises = np.insert(rises, 0, trial_start_idx)
    return np.sort(np.concatenate([rises, falls]))


def get_trial_signal_mode(iteration_pulse_signal_trial, behavior_time_vector_trial):

    # If iterations in trial are less than the ones in behavior, the mode was the counterbit
    iter_samples = np.where(np.diff(iteration_pulse_signal_trial) == 1)

    if iter_samples[0].shape[0] < (behavior_time_vector_trial.shape[0] * 3 / 4):
        mode = "counter_bit0"
    else:
        mode = "pulse_signal"

    print("mode deduction: ", mode)

    return mode


def mode_offsets(mode, rate):
    """Samples from trial rise to window start and from window end to next rise."""
    if mode == "counter_bit0":
        after, before = 1, 1
    elif mode == "pulse_signal":
        after, before = -6, 6
    else:
        raise ValueError(f"Unknown iteration signal mode {mode!r}")
    return int(rate * after / 1000), int(rate * before / 1000)


# How far before its trial TTL a first-iteration pulse may still be moved into its trial when the log's counts say it
# belongs there (_settle_boundaries). Seen: 4.65 ms (Ryan Cho, 2026-01-21), 6.20 and 7.42 ms (recording 888),
# 10.195 ms (Ryan Cho's d1_785_dual, 2026-04-24).
# ViRMEn's previous iteration is about one frame (16.7 ms) earlier still.
MAX_FIRST_PULSE_LEAD_SECONDS = 0.011


def _settle_boundaries(cuts, edges, trial_rises, logged, rate):
    """Move single pulses across trial boundaries where that makes both trials' counts equal the log's.

    The fixed 6 ms boundary misplaces a first-iteration pulse that leads its trial TTL by more (recording 888: 6.20 and
    7.42 ms), which leaves one trial a pulse over and the next a pulse short. Only that exact pattern is repaired, only
    for a pulse within MAX_FIRST_PULSE_LEAD_SECONDS before the trial TTL, and only when both trials then match. Every
    other mismatch is left for the count check to refuse.
    """
    reach = int(rate * MAX_FIRST_PULSE_LEAD_SECONDS)
    cuts = cuts.copy()
    if len(logged) and cuts.size and cuts[0] > 0:
        # The first trial has no previous trial to take its early pulse; one short with a pulse just ahead gets it.
        end = cuts[1] if cuts.size > 1 else edges.size
        if (
            end - cuts[0] == logged[0] - 1
            and edges[cuts[0] - 1] >= trial_rises[0] - reach
        ):
            cuts[0] -= 1
    for t in range(1, min(len(logged), cuts.size)):
        end = cuts[t + 1] if t + 1 < cuts.size else edges.size
        before, after = cuts[t] - cuts[t - 1], end - cuts[t]
        over = (before, after) == (logged[t - 1] + 1, logged[t] - 1)
        under = (before, after) == (logged[t - 1] - 1, logged[t] + 1)
        if over and edges[cuts[t] - 1] >= trial_rises[t] - reach:
            cuts[t] -= 1
        elif under and edges[cuts[t]] < trial_rises[t]:
            cuts[t] += 1
    return cuts


def _pulse_edges_by_trial(trial_starts, iteration_line, rate, logged=None):
    # The first iteration can lead the trial TTL. Use the same boundary for
    # both adjacent trials so no edge can be dropped or assigned twice.
    window_start, _ = mode_offsets("pulse_signal", rate)
    edges = rising_edges(iteration_line)
    cuts = np.searchsorted(edges, trial_starts + 1 + window_start)
    if logged is not None:
        cuts = _settle_boundaries(cuts, edges, trial_starts + 1, logged, rate)
    ends = np.append(cuts[1:], edges.size)[: cuts.size]
    return [edges[start:end] for start, end in zip(cuts, ends, strict=True)]


def pulse_iteration_edges(trial_line, iteration_line, rate, logged=None):
    """Return per-trial iteration TTL rises, including the real first iteration.

    `logged` is each logged trial's iteration count; with it, a first-iteration pulse that leads its trial TTL by more
    than the 6 ms window is moved into its trial when both trials' counts then match the log.
    """
    trial_starts, _ = get_idx_trial_start(trial_line)
    return _pulse_edges_by_trial(trial_starts, iteration_line, rate, logged)


def get_iteration_sample_vector_from_digital_lines_pulses(
    trial_pulse_signal,
    iteration_pulse_signal,
    nidq_sampling_rate,
    num_behavior_trials,
    behavior_time_vector,
    mode=None,
) -> dict:
    trial_starts, _ = get_idx_trial_start(trial_pulse_signal)
    n_trials = min(trial_starts.size, num_behavior_trials)
    if mode is None and n_trials:
        start_shift, _ = mode_offsets("pulse_signal", nidq_sampling_rate)
        left = max(0, trial_starts[0] + start_shift)
        right = (
            trial_starts[1] + start_shift + 1
            if trial_starts.size > 1
            else iteration_pulse_signal.size
        )
        mode = get_trial_signal_mode(
            iteration_pulse_signal[left:right], behavior_time_vector[0]
        )
    if mode is None:
        return dict(iter_start_idx=_objects([]), iter_times_idx=_objects([]), mode=None)

    after, before = mode_offsets(mode, nidq_sampling_rate)
    if mode == "pulse_signal":
        measured_edges = _pulse_edges_by_trial(
            trial_starts,
            iteration_pulse_signal,
            nidq_sampling_rate,
            [np.size(times) for times in behavior_time_vector],
        )
        # BehaviorSync keeps the trial TTL at iteration 1. The pure edge API
        # above exposes all measured iteration TTLs for probe-clock alignment.
        iter_start_idx = [edges - 1 for edges in measured_edges[:n_trials]]
        for start, indices in zip(trial_starts[:n_trials], iter_start_idx, strict=True):
            if indices.size:
                indices[0] = start
    else:
        trial_ends = np.append(trial_starts[1:], trial_pulse_signal.size)
        iter_start_idx = [
            get_idx_iter_start_counterbit(
                iteration_pulse_signal[start + after : end - before], start
            )
            for start, end in zip(
                trial_starts[:n_trials], trial_ends[:n_trials], strict=True
            )
        ]
    iter_times_idx = [
        (indices - indices[0]) / nidq_sampling_rate if indices.size else np.empty(0)
        for indices in iter_start_idx
    ]
    return dict(
        iter_start_idx=_objects(iter_start_idx),
        iter_times_idx=_objects(iter_times_idx),
        mode=mode,
    )


def _words_from_lines(lines):
    weights = np.left_shift(np.int64(1), np.arange(lines.shape[0]))
    return weights @ lines


def get_iteration_sample_vector_from_digital_lines_word(digital_array, time, iterstart):

    # First, transform digital lines into a number, save in an array of integers
    #      ... and also get start and end time
    iterations_raw = _words_from_lines(digital_array[1:])
    recording_start = np.min(np.where(iterations_raw > 0))  # first chane of testlist
    recording_end = (
        np.where(np.abs(np.diff(iterations_raw)) > 0)[0][-1] + 200
    )  # Adding a random 200 measurements, so ~40ms at our usual 5kHz sampling rate.

    # Second, transform `iterations_raw` into `framenumber_in_trial` and `trialnumber`
    framenumber_in_trial = np.zeros(len(iterations_raw)) * np.nan
    trialnumber = np.zeros(len(iterations_raw)) * np.nan
    current_trial = 0
    overflow = 0
    iter_start_idx = []
    for idx, frame_number in enumerate(iterations_raw):
        if (idx > recording_start) & (idx < recording_end):
            if (frame_number == 0) & (
                iterations_raw[idx - 1] == 127
            ):  # At the reset, add 128
                overflow = overflow + 1
            if (
                (frame_number == 0)
                & (iterations_raw[idx - 1] != 127)
                & (iterations_raw[idx - 1] != 0)
                & (iterations_raw[idx - 2] == 127)
            ):  # Unlucky reset if happened to be sampled at the wrong time
                overflow = overflow + 1
                framenumber_in_trial[idx - 1] = (
                    frame_number + overflow * 128 - 1
                )  # In case this happened, the previous sample has to be corrected
            # Keep track of trial number
            endflag = framenumber_in_trial[idx - 1] == (
                len(time[current_trial])
            )  # Trial end has been reached.
            transitionflag = frame_number < 3  # Next trial should start at zero again
            if endflag & transitionflag:  # Only at the transitions
                current_trial = current_trial + 1  # Increases trial count
                overflow = 0  # Reset the 7 bit counter
                iter_start_idx.append(idx)  # Make a note when this happened
            framenumber_in_trial[idx] = frame_number + overflow * 128 - 1
            trialnumber[idx] = current_trial
    trial_list = np.array(
        np.unique(trialnumber[np.isfinite(trialnumber)]), dtype=np.int32
    )

    # Fourth, find and remove the nidaq glitches
    # These are single samples where the iteration number is corrupted
    # ... likely because sampling happened faster than output of the behavior PC.
    # This is also where skipped frames are detected.

    # Find the glitches
    din = np.diff(framenumber_in_trial)
    trial_transitions = np.where(np.diff(trialnumber))
    glitches = []
    for candidate in np.where(np.logical_or(din > 1, din < 0))[
        0
    ]:  # skipped frames or counting down
        if np.sum(candidate == trial_transitions) == 0:
            glitches = np.append(glitches, candidate)
    glitches = np.array(glitches, dtype=np.int32)

    # Attempt to remove them
    skipped_frames = 0
    for g in glitches:
        if framenumber_in_trial[g] < framenumber_in_trial[g + 2]:
            if (
                framenumber_in_trial[g + 2] - framenumber_in_trial[g] == 2
            ):  # skipped frame, should be very rare
                framenumber_in_trial[g + 1] = framenumber_in_trial[g] + 1
                skipped_frames = skipped_frames + 1
            else:  # If random number, nidaq sample in the middle of update.
                framenumber_in_trial[g + 1] = framenumber_in_trial[g]

    # This point we have framenumber_in_trial and trialnumber. Now just some refactoring to fit into the usual data structure
    iteration_vector_output = dict()

    iteration_vector_output["trialnumber_vector_samples"] = trialnumber
    iteration_vector_output["framenumber_vector_samples"] = framenumber_in_trial

    iter_start_idx = []
    for t in trial_list:
        iter_start_idx.append(
            np.arange(0, framenumber_in_trial[trialnumber == t][-1], 1)
        )
    iteration_vector_output["iter_start_idx"] = _objects(iter_start_idx)

    return iteration_vector_output


def assert_iteration_samples_count(iteration_sample_idx_output, behavior_time_vector):
    # Assert that vector sync pulses match behavior time vector

    # Count trial count differences
    trial_count_diff = np.abs(
        iteration_sample_idx_output.shape[0] - (behavior_time_vector.shape[0])
    )

    trials_diff_iteration_small = list()
    trials_diff_iteration_big = list()
    for idx_trial, iter_trials in enumerate(
        iteration_sample_idx_output[: len(behavior_time_vector)]
    ):
        if iter_trials.shape[0] != behavior_time_vector[idx_trial].shape[0]:
            print(
                "trial#",
                idx_trial,
                "iterPulses:",
                iter_trials.shape[0],
                "IterBeh:",
                behavior_time_vector[idx_trial].shape[0],
                "Difference (",
                behavior_time_vector[idx_trial].shape[0] - iter_trials.shape[0],
                ")",
            )
        # For each trial iteration # should be equal to the behavioral file iterations
        if iter_trials.shape[0] != behavior_time_vector[idx_trial].shape[0]:
            if (
                np.abs(iter_trials.shape[0] - behavior_time_vector[idx_trial].shape[0])
                < 6
            ):
                trials_diff_iteration_small.append(idx_trial)
            else:
                trials_diff_iteration_big.append(idx_trial)

    return trial_count_diff, trials_diff_iteration_big, trials_diff_iteration_small


def evaluate_sync_process(
    trial_count_diff,
    trials_diff_iteration_big,
    trials_diff_iteration_small,
    total_trials,
):
    """
    Check if all sync process ran smoothly, we need to redo some trials or it's not worth it

    Return status
      = 1, synced perfectly
      = 0, missed by just a couple pulses, resync
      = -1, missed by a lot, error
    """

    if len(trials_diff_iteration_big) > 1:
        print("Missed by a lot some trials: ", trials_diff_iteration_big)
        status = -1
        return status

    if (
        len(trials_diff_iteration_big) == 1
        and trials_diff_iteration_big[0] == total_trials - 1
    ):
        print(
            "Missed by a lot last trial: (Assume recording stopped earlier) ",
            trials_diff_iteration_big,
        )
        status = 1
        return status

    # All trials synced perfectly
    if trial_count_diff == 0 and len(trials_diff_iteration_small) == 0:
        print("Synced perfectly xxxxxxxxxxxxxx")
        status = 1
        return status

    # We miss last trial (surely recording was stop before behavior)
    if trial_count_diff < 2 and len(trials_diff_iteration_small) == 0:
        print("Missed one trial signal xxxxxxxxxxxxxx")
        status = -1
        return status

    # Iterations differ in more than two trials
    if len(trials_diff_iteration_small) > 2:
        print(
            "Missed iteration count on many trials: ", len(trials_diff_iteration_small)
        )
        status = -1
        return status

    if trial_count_diff < 2 and len(trials_diff_iteration_small) <= 2:
        print("Missed num trials: ", trial_count_diff)
        print(
            "Missed iteration count in how many trials: ",
            len(trials_diff_iteration_small),
        )
        print("Trying to fix trials")
        status = 0
        return status

    else:
        status = -1
        print("Missed by a lot of trials, everything different or missing")
        return status


def fix_missing_iteration_trials(
    trials_diff_iteration_small, iteration_dict, behavior_times, nidq_sampling_rate
):
    # Fix and insert missing synced iteration vectors

    print("trials_diff_iteration_small", trials_diff_iteration_small)
    print(type(trials_diff_iteration_small))

    # For each bad synced trial (Should be only a few)
    for i in range(len(trials_diff_iteration_small)):
        # Insert missing iterations on synced vector
        idx_trial = trials_diff_iteration_small[i]
        status, new_iter_start = insert_missing_synced_iteration(
            iteration_dict["iter_start_idx"][idx_trial],
            iteration_dict["iter_times_idx"][idx_trial],
            behavior_times[idx_trial].flatten(),
        )

        if not status:
            raise ValueError("Coud not find missing iteration in trial")

        iteration_dict["iter_start_idx"][idx_trial] = new_iter_start

        # Get new synced time vector for trial
        new_times = new_iter_start / nidq_sampling_rate
        new_times = new_times - new_times[0]
        iteration_dict["iter_times_idx"][idx_trial] = new_times

        # Fix framenumber in the sample vector
        # for j in range(new_iter_start.shape[0]-1):
        #    iteration_dict['framenumber_vector_samples'][new_iter_start[j]:new_iter_start[j+1]] = j+1

        # Last iteration fixed as well
        # next_trial = idx_trial+1
        # start_iteration_next_trial = iteration_dict['iter_start_idx'][next_trial][0]

        # print('next_trial ........', next_trial)
        # print('last iteration of this trial so far', new_iter_start[-1])
        # print('start next trial iteration', start_iteration_next_trial)

        # iteration_dict['framenumber_vector_samples'][new_iter_start[-1]:start_iteration_next_trial] = new_iter_start.shape[0]

    return iteration_dict


def _separated_peaks(values, height, distance):
    # Find local maxima, taking the midpoint of a flat peak, then retain
    # the tallest peaks first when enforcing the sample separation.
    boundaries = np.r_[0, np.flatnonzero(values[1:] != values[:-1]) + 1, values.size]
    starts, ends = boundaries[1:-2], boundaries[2:-1]
    valid = (
        (values[starts] >= height)
        & (values[starts] > values[starts - 1])
        & (values[starts] > values[ends])
    )
    peaks = (starts[valid] + ends[valid] - 1) // 2
    keep = np.ones(peaks.size, dtype=bool)
    for i in np.argsort(values[peaks])[::-1]:
        if keep[i]:
            neighbors = np.abs(peaks - peaks[i]) < distance
            keep[neighbors] = False
            keep[i] = True
    return peaks[keep]


def insert_missing_synced_iteration(
    synced_iteration_vector, synced_time_vector, behavior_time_vector
):
    # Check where is more likely we miss an iteration pulse and insert it to iteration_vector

    status = 1
    print("synced_iteration_vector", synced_iteration_vector.shape[0])
    print("synced_time_vector", synced_time_vector.shape[0])
    print("behavior_time_vector", behavior_time_vector.shape[0])

    # Get in which indexes we get a "peak" of non matching times...
    if synced_time_vector.shape[0] >= behavior_time_vector.shape[0]:
        print(
            "More pulses than behavior iterations, check other method"
        )  # Christian: What is the other method?
        status = -1
        return status, np.empty(0)
    else:
        diff_vector = np.diff(
            synced_time_vector - behavior_time_vector[: synced_time_vector.shape[0]]
        )
        # In case last peak is at the end of trial (append 0 to detect it)
        diff_vector = np.append(diff_vector, np.array([0]))

    peaks = _separated_peaks(diff_vector, height=0.05, distance=20)

    print("peaks here .............", peaks)
    print(peaks.shape)

    # Insert extra iterations as a new "iteration" start to match behavior iterations
    new_synced_iteration_vector = synced_iteration_vector.copy()
    for i in range(peaks.shape[0]):
        value_insert = (
            synced_iteration_vector[peaks[i]] + synced_iteration_vector[peaks[i] + 1]
        ) / 2
        new_synced_iteration_vector = np.insert(
            new_synced_iteration_vector, peaks[i], value_insert
        )

    if new_synced_iteration_vector.shape[0] != behavior_time_vector.shape[0]:
        print("with peak strategy, could not find correct missing iterations")
        status = -1
        return status, np.empty(0)

    return status, new_synced_iteration_vector


# Deprecated
def behavior_sync_frame_counter_method(
    digital_array,
    behavior_time_vector,
    session_trial_keys,
    nidq_sampling_rate,
    bit_start,
    number_bits,
):

    max_count = np.power(2, number_bits) - 1

    # 2: transform the digital lines into a number, save in an array of integers
    #      ... and also get start and end time
    iterations_raw = _words_from_lines(digital_array[bit_start:])
    recording_start = np.min(
        np.where(iterations_raw > 0)
    )  # Get start of recording: first change of testlist
    dt = int(0.04 * nidq_sampling_rate)
    recording_end = (
        np.where(np.abs(np.diff(iterations_raw)) > 0)[0][-1] + dt
    )  # Get end of recording

    # 3: transform `iterations_raw` into `framenumber_in_trial` and `trialnumber`
    # iterations_raw is just a number between 0 and max_count+1. Some math has to be done to obtain:
    # framenumber_in_trial has the length of the number of samples of the NIDAQ card, and every entry is the currently presented iteration number of the VR in the respective trial.
    # trialnumber has the length of the number of samples of the NIDAQ card, and every entry is the current trial.
    #
    # NOTE: some minor glitches have to be catched, if a NIDAQ sample happenes to be recorded while the VR System updates the iteration number.
    framenumber_in_trial = np.zeros(len(iterations_raw)) * np.nan
    trialnumber = np.zeros(len(iterations_raw)) * np.nan
    current_trial = 0
    overflow = (
        0  # This variable keep track whenever the reset from max_count to 0 happens.
    )
    for idx, frame_number in enumerate(iterations_raw):
        if (idx > recording_start) & (idx < recording_end):
            # print(iterations_raw2[idx], frame_number)
            if (frame_number == 0) & (
                iterations_raw[idx - 1] == max_count
            ):  # At the reset, add max_count+1
                overflow = overflow + 1
            if (
                (frame_number == 0)
                & (iterations_raw[idx - 1] != max_count)
                & (iterations_raw[idx - 1] != 0)
                & (iterations_raw[idx - 2] == max_count)
            ):  # Unlucky reset if happened to be sampled at the wrong time
                overflow = overflow + 1
                framenumber_in_trial[idx - 1] = (
                    frame_number + overflow * (max_count + 1) - 1
                )  # In case this happened, the previous sample has to be corrected
            # Keep track of trial number
            endflag = framenumber_in_trial[idx - 1] == (
                len(behavior_time_vector[current_trial])
            )  # Trial end has been reached.

            transitionflag = (
                frame_number == 2
            )  # Next trial should start at zero again (it starts with two ??)
            if endflag & transitionflag:  # Only at the transitions
                current_trial = current_trial + 1  # Increases trial count
                overflow = 0  # Reset the 7 bit counter for the next trial

            if overflow == 0:
                framenumber_in_trial[idx] = frame_number
            else:
                framenumber_in_trial[idx] = (
                    frame_number + overflow * (max_count + 1) - 1
                )

            trialnumber[idx] = current_trial
    trial_list = np.array(
        np.unique(trialnumber[np.isfinite(trialnumber)]), dtype=np.int64
    )

    # 4: find and remove additional NIDAQ glitches of two types:
    # a) single samples where the iteration number is corrupted because sampling happened faster than output of the behevior PC.
    # b) Skipped frames are detected and filled in.
    # Find the glitches
    din = np.diff(framenumber_in_trial)
    trial_transitions = np.where(np.diff(trialnumber))
    glitches = []
    for candidate in np.where(np.logical_or(din > 1, din < 0))[
        0
    ]:  # skipped frames or counting down
        if np.sum(candidate == trial_transitions) == 0:
            glitches = np.append(glitches, candidate)
    glitches = np.array(glitches, dtype=np.int64)
    # Attempt to remove them
    skipped_frames = 0
    for g in glitches:
        if framenumber_in_trial[g] < framenumber_in_trial[g + 2]:
            if (
                framenumber_in_trial[g + 2] - framenumber_in_trial[g] == 2
            ):  # skipped frame, should be very rare
                framenumber_in_trial[g + 1] = framenumber_in_trial[g] + 1
                skipped_frames = skipped_frames + 1
            else:  # If random number, nidaq sample in the middle of update.
                framenumber_in_trial[g + 1] = framenumber_in_trial[g]

    # A set of final asserts, making sure that the code worked as intended
    assert len(trial_list) == len(
        session_trial_keys
    )  # Make sure the trial number is correct.
    assert np.sum(np.diff(framenumber_in_trial) > 1) == 0  # No frames should be skipped
    assert np.sum(np.diff(framenumber_in_trial) < 0) < len(
        trial_list
    )  # Negative iterations only at trial transitions
    iterations_test = 0
    for t in trial_list:
        iterations_test = (
            iterations_test + framenumber_in_trial[trialnumber == t][-1]
        )  # Integrate number of iterations
        assert framenumber_in_trial[trialnumber == t][-1] == len(
            behavior_time_vector[t]
        )  # Make sure number of nidaq-frames in each trial is identical to dj record:
        nidaqtime = np.sum(trialnumber == t) / nidq_sampling_rate
        matlabtime = np.max(behavior_time_vector[t])
        assert (
            ((nidaqtime - matlabtime) / matlabtime) < 0.1
        )  # # Make sure the nidaq-trial-duration and dj records are consistent; 10% arbitrarily chosen
    # dj_duration = iterstart[-1] + len(behavior_time_vector[-1])
    # assert np.abs(nidaq_duration - dj_duration) < 3 # at most two frames off - sometimes this happens at the beginning/end of the recording

    # If this is done, and the asserts are passed, insert the data into the database

    return (framenumber_in_trial, trialnumber)


def get_iteration_intertrial_from_virmen_time(
    trial_pulse_signal, nidq_sampling_rate, num_behavior_trials, behavior_time_vector
):

    # Get idx samples trial starts
    trial_start_idx, _ = get_idx_trial_start(trial_pulse_signal)

    if trial_start_idx.size < num_behavior_trials:
        raise ValueError(
            f"Only {trial_start_idx.size} trial pulses for {num_behavior_trials} logged trials"
        )

    iter_start_idx = []
    for i in range(num_behavior_trials):
        new_synced_iteration_vector = trial_start_idx[i] + np.int64(
            behavior_time_vector[i] * nidq_sampling_rate
        )
        iter_start_idx.append(new_synced_iteration_vector.reshape(-1))

    iter_start_idx = _objects(iter_start_idx)

    return trial_start_idx, iter_start_idx


def get_full_vector_samples(iter_start_idx_vectors, nidq_sampling_rate, total_samples):

    framenumber_vector_samples = np.zeros(total_samples) * np.nan
    trialnumber_vector_samples = np.zeros(total_samples) * np.nan

    for i in range(len(iter_start_idx_vectors)):
        this_trial_iter_vector = iter_start_idx_vectors[i]
        if i < len(iter_start_idx_vectors) - 1:
            next_trial_iter_vector = iter_start_idx_vectors[i + 1]

        # Fill vector samples
        for j in range(this_trial_iter_vector.shape[0] - 1):
            framenumber_vector_samples[
                this_trial_iter_vector[j] : this_trial_iter_vector[j + 1]
            ] = j + 1

        # Last iteration # is from start of iteration to end of trial
        if i < len(iter_start_idx_vectors) - 1:
            trialnumber_vector_samples[
                this_trial_iter_vector[0] : next_trial_iter_vector[0]
            ] = i + 1
            framenumber_vector_samples[
                this_trial_iter_vector[-1] : next_trial_iter_vector[0]
            ] = this_trial_iter_vector.shape[0]
        # For last trial, lets finish it 1s after last iteration detected
        else:
            # print('total_samples', total_samples)
            # print('this_trial_iter_vector[-1]', this_trial_iter_vector[-1])
            # print('this_trial_iter_vector[0]', this_trial_iter_vector[0])
            # print('this_trial_iter_vector[-1]+int(nidq_sampling_rate)', this_trial_iter_vector[-1]+int(nidq_sampling_rate))
            trialnumber_vector_samples[
                this_trial_iter_vector[0] : this_trial_iter_vector[-1]
                + int(nidq_sampling_rate)
            ] = i + 1
            framenumber_vector_samples[
                this_trial_iter_vector[-1] : this_trial_iter_vector[-1]
                + int(nidq_sampling_rate)
            ] = this_trial_iter_vector.shape[0]

    return trialnumber_vector_samples, framenumber_vector_samples


def get_time_vector_as_behavior(trial_idx_vector, nidq_sampling_rate):

    first_iter_session = trial_idx_vector[0][0]
    time_0 = first_iter_session / nidq_sampling_rate

    trial_times_ind = []
    trial_times_full = []

    for i in range(trial_idx_vector.shape[0]):
        time_vector = trial_idx_vector[i] / nidq_sampling_rate
        time_vector_ind = time_vector - time_vector[0]
        time_vector_full = time_vector - time_0

        trial_times_ind.append(time_vector_ind)
        trial_times_full.append(time_vector_full)

    trial_times_ind = _objects(trial_times_ind)
    trial_times_full = _objects(trial_times_full)

    return trial_times_ind, trial_times_full


def get_time_vector(trial_index_nidq, nidq_sampling_rate):

    time_vector = np.arange(0, trial_index_nidq.shape[0])
    time_vector = time_vector.astype(np.float64)
    time_vector = time_vector / nidq_sampling_rate

    session_start_index = np.where(trial_index_nidq == 1)[0][0]
    time_vector -= time_vector[session_start_index]

    return time_vector


def get_index_type_vectors(trial_index_nidq, iteration_index_nidq, nidq_sampling_rate):

    status = False

    trial_index_nidq = trial_index_nidq.copy()
    iteration_index_nidq = iteration_index_nidq.copy()

    first_non_nan = np.where(~np.isnan(trial_index_nidq))[0][0]

    trial_index_nidq[:first_non_nan] = 0
    iteration_index_nidq[:first_non_nan] = -1

    idx_trial = np.where((np.diff(trial_index_nidq)) == 1)[0] + 1
    idx_iteration = np.where((np.diff(iteration_index_nidq)) == 1)[0] + 1

    idx_iteration_final = []
    for i in range(idx_trial.shape[0]):
        if i < idx_trial.shape[0] - 1:
            iterations_this_trial = idx_iteration[
                (idx_iteration > idx_trial[i]) & (idx_iteration < idx_trial[i + 1])
            ]
        else:
            iterations_this_trial = idx_iteration[(idx_iteration > idx_trial[i])]
        idx_this_trial_iterations = np.insert(iterations_this_trial, 0, idx_trial[i])

        idx_iteration_final.append(idx_this_trial_iterations)

    trial_index_nidq[:first_non_nan] = np.nan
    iteration_index_nidq[:first_non_nan] = np.nan

    trial_index_nidq2, iteration_index_nidq2 = get_full_vector_samples(
        idx_iteration_final, nidq_sampling_rate, trial_index_nidq.shape[0]
    )

    iteration_equal = np.allclose(
        iteration_index_nidq, iteration_index_nidq2, equal_nan=True
    )
    trial_equal = np.allclose(trial_index_nidq, trial_index_nidq2, equal_nan=True)

    print("iteration_equal", iteration_equal)
    print("trial_equal", trial_equal)

    print(
        "np.where(np.isnan(iteration_index_nidq))[0].shape",
        np.where(np.isnan(iteration_index_nidq))[0].shape,
    )
    print(
        "np.where(np.isnan(iteration_index_nidq2))[0].shape",
        np.where(np.isnan(iteration_index_nidq2))[0].shape,
    )

    if trial_equal and iteration_equal:
        status = True

    return status, idx_trial, idx_iteration_final


def get_index_trial_vector_from_iteration(iteration_start_idx):

    trial_start_idx = np.zeros(len(iteration_start_idx), dtype=np.int64)

    for i in range(len(iteration_start_idx)):
        trial_start_idx[i] = iteration_start_idx[i][0]

    return trial_start_idx


def get_shift_vector(
    synced_time_vector,
    behavior_time_vector,
    base_size=40,
    initial_sample=0,
    samples_shift=100,
):

    diff_size = np.abs(synced_time_vector.shape[0] - behavior_time_vector.shape[0])

    baseline_diff = (
        synced_time_vector[initial_sample:base_size]
        - behavior_time_vector[initial_sample:base_size]
    )

    """
    while(1):

        base_greater = np.where(baseline_diff >0)
        base_greater = base_greater[0]

        if base_greater.shape[0] > 0 and synced_time_vector.shape[0] < behavior_time_vector.shape[0]:
            idx_first = base_greater[0]
            time_bef = behavior_time_vector[idx_first] - behavior_time_vector[idx_first-1]


            synced_time_vector = np.insert(synced_time_vector, idx_first, synced_time_vector[idx_first-1]+time_bef)
            baseline_diff = synced_time_vector[initial_sample:base_size] - behavior_time_vector[initial_sample:base_size]
        else:
            break
    """

    median_diff = np.median(baseline_diff)
    max_diff = np.median(baseline_diff) + 0.007
    min_diff = np.median(baseline_diff) - 0.007

    vec_shift = np.zeros((synced_time_vector.shape[0] - base_size), dtype=int)
    for i in range(synced_time_vector.shape[0] - base_size):
        idx_start = initial_sample + i + 1
        idx_end = base_size + i + 1

        this_bt = behavior_time_vector[idx_start:idx_end]
        this_iv = synced_time_vector[idx_start:idx_end]

        median_ori = np.median(this_iv - this_bt)

        if median_ori >= min_diff and median_ori < max_diff:
            vec_shift[i] = 0
            sign = 0
        elif median_ori < min_diff:
            sign = 1
        else:
            sign = -1

        new_sign = sign
        if sign != 0:
            for j in range(1, samples_shift):
                if new_sign == 1:
                    if idx_end + j > synced_time_vector.shape[0]:
                        this_iv = synced_time_vector[idx_start + j :]
                        this_bt = this_bt[:-1]
                    else:
                        this_iv = synced_time_vector[idx_start + j : idx_end + j]
                else:
                    this_iv = synced_time_vector[idx_start - j : idx_end - j]

                median_now = np.median(this_iv - this_bt)

                if median_now >= min_diff and median_now < max_diff:
                    vec_shift[i] = j * new_sign
                    break
                elif median_now < min_diff:
                    new_sign = 1
                else:
                    new_sign = -1

                if new_sign != sign:
                    if np.abs(median_ori - median_diff) < np.abs(
                        median_now - median_diff
                    ):
                        vec_shift[i] = 0
                    else:
                        vec_shift[i] = j * sign
                    break

                if j == samples_shift - 1:
                    # print('Extreme case !!!')
                    vec_shift[i] = j * sign

    new_synced_time_vector = synced_time_vector.copy()
    mid_point = int(initial_sample + base_size / 2)
    for i in range(vec_shift.shape[0]):
        new_synced_time_vector[mid_point + i] = synced_time_vector[
            mid_point + i + vec_shift[i]
        ]

    idx_end = mid_point + vec_shift.shape[0] - 1
    for i in range(idx_end, new_synced_time_vector.shape[0]):
        if i + vec_shift[-1] < new_synced_time_vector.shape[0]:
            new_synced_time_vector[i] = synced_time_vector[i + vec_shift[-1]]

    max_shift = np.max(np.abs(vec_shift))

    if max_shift > diff_size and diff_size != 1:
        pass
        # print('max_shift', max_shift)
        # print('diff_size', diff_size)
        # print('walaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')
        # raise ValueError('more max shift than diff size')

    return new_synced_time_vector, vec_shift, [min_diff, median_diff, max_diff]


def fix_shifted_sync_vector(
    synced_time_vector, behavior_time_vector, vec_shift, initial_sample=0, base_size=40
):

    mid_point = int(initial_sample + base_size / 2)
    new_synced_time_vector = synced_time_vector.copy()

    diff_vec_shift = np.diff(vec_shift)
    where_insert_iteration = np.where(diff_vec_shift != 0)
    where_insert_iteration = where_insert_iteration[0]
    # print('where_insert_iteration', where_insert_iteration)

    find = np.full(4, 1)
    correlation_result = np.correlate(diff_vec_shift == 0, find)
    consecutive_zeros = np.flatnonzero(correlation_result == 4)

    index_shift = 0
    index_borrow_virmen = list()
    for _ in range(len(where_insert_iteration)):
        stable_parts = np.where(consecutive_zeros > where_insert_iteration[index_shift])
        stable_parts = stable_parts[0]

        if stable_parts.shape[0] > 0:
            index_borrow_virmen.append(
                [
                    where_insert_iteration[index_shift],
                    consecutive_zeros[stable_parts[0]],
                ]
            )
            next_borrow_start = np.where(
                where_insert_iteration > consecutive_zeros[stable_parts[0]]
            )
            next_borrow_start = next_borrow_start[0]
            if next_borrow_start.shape[0] > 0:
                index_shift = next_borrow_start[0]
            else:
                break
        else:
            print("Extreme case diff vec shift")

            index_borrow_virmen.append(
                [where_insert_iteration[index_shift], diff_vec_shift.shape[0]]
            )
            print("index_borrow_virmen", index_borrow_virmen)
            break

    # print('index_borrow_virmen', index_borrow_virmen)

    # for i in range(where_insert_iteration.shape[0]):
    index_diff_e = -1
    borrowed_indexes = list()
    for i in range(len(index_borrow_virmen)):
        if index_diff_e > index_borrow_virmen[i][0] + mid_point:
            continue

        for j in range(100):
            index_diff_s = index_borrow_virmen[i][0] + mid_point - 1
            index_diff_e = index_borrow_virmen[i][1] + mid_point + 1

            if j >= 1:
                index_diff_s = index_diff_s - 1
            if j > 1:
                index_diff_e = index_diff_e + j - 1

            # print('index_diff_vec', index_diff_s, index_diff_e)
            # print('diff_vec_shift[index_diff] ', diff_vec_shift[index_diff_vec-1:index_diff_vec+1] )

            # print('behavior_time_vector', behavior_time_vector[index_diff_s-1:index_diff_e+2])
            # print('new_synced_time_vector2', new_synced_time_vector2[index_diff_s-1:index_diff_e+2])

            time_iteration = (
                behavior_time_vector[index_diff_s : index_diff_e + 1]
                - behavior_time_vector[index_diff_s]
            )
            # print('time_iteration', time_iteration)

            new_synced_time_vector[index_diff_s : index_diff_e + 1] = (
                np.repeat(
                    new_synced_time_vector[index_diff_s],
                    index_diff_e - index_diff_s + 1,
                )
                + time_iteration
            )

            check_diff = np.diff(
                new_synced_time_vector[index_diff_s : index_diff_e + 2]
            )
            idx_back_time = np.where(check_diff <= 0.0005)
            idx_back_time = idx_back_time[0]
            if idx_back_time.shape[0] == 0:
                break

        borrowed_indexes.append([index_diff_s, index_diff_e + 1])
        # print('new_synced_time_vector2', new_synced_time_vector2[index_diff_s-1:index_diff_e+2])
        # print('diff new_synced_time_vector2', np.diff(new_synced_time_vector2[index_diff_s-1:index_diff_e+2]))
        # print('diff new_synced_time_vector2', np.diff(behavior_time_vector[index_diff_s-1:index_diff_e+2]))

    return new_synced_time_vector, borrowed_indexes


def fix_sync_vector_greater(sync_time_vector, behavior_time_vector):

    new_sync_time_vector = sync_time_vector.copy()

    diff_vecs = (
        new_sync_time_vector - behavior_time_vector[: new_sync_time_vector.shape[0]]
    )

    idx_plus = np.where(diff_vecs > 0)
    idx_plus = idx_plus[0]

    break_points = np.where(np.diff(idx_plus) != 1)[0] + 1
    grouped_sections = np.split(idx_plus, break_points)

    borrowed_indexes = []
    for i in range(len(grouped_sections)):
        if grouped_sections[i].shape[0] > 0:
            idx_start = grouped_sections[i][0] - 1
            idx_end = grouped_sections[i][-1]

            time_vector = (
                behavior_time_vector[idx_start : idx_end + 1]
                - behavior_time_vector[idx_start]
            )
            new_sync_time_vector[idx_start : idx_end + 1] = (
                np.repeat(new_sync_time_vector[idx_start], idx_end - idx_start + 1)
                + time_vector
            )

            borrowed_indexes.append([idx_start, idx_end])

    return new_sync_time_vector, borrowed_indexes


def complete_last_part_sync_vec(sync_time_vector, behavior_time_vector):

    new_sync_time_vector = sync_time_vector.copy()

    diff_size = behavior_time_vector.shape[0] - new_sync_time_vector.shape[0]

    borrowed_indexes = []
    if diff_size > 0:
        diff_size = diff_size + 1

        last_part_bt = (
            behavior_time_vector[-diff_size:] - behavior_time_vector[-diff_size]
        )
        insert_part = np.repeat(new_sync_time_vector[-1], diff_size) + last_part_bt
        # print('last_part_bt',last_part_bt)

        # print('insert_part',insert_part)

        new_sync_time_vector = np.append(new_sync_time_vector, insert_part[1:])
        borrowed_indexes.append(
            [
                behavior_time_vector.shape[0] - diff_size,
                behavior_time_vector.shape[0] - 1,
            ]
        )

    return new_sync_time_vector, borrowed_indexes


def fix_iter_vector(
    synced_iteration_vector,
    synced_time_vector,
    original_time_vector,
    nidq_sampling_rate,
):

    new_synced_iteration_vector = synced_iteration_vector.copy()

    ori_shape = original_time_vector.shape[0]
    new_shape = synced_time_vector.shape[0]
    diff_iter_times_idx = original_time_vector - synced_time_vector[:ori_shape]

    first_iter = synced_iteration_vector[0]
    for i in range(diff_iter_times_idx.shape[0]):
        if diff_iter_times_idx[i] != 0:
            new_synced_iteration_vector[i] = first_iter + int(
                synced_time_vector[i] * nidq_sampling_rate
            )

    if ori_shape != new_shape:
        last_iterations = np.round(
            first_iter + synced_time_vector[ori_shape:] * nidq_sampling_rate
        )
        new_synced_iteration_vector = np.append(
            new_synced_iteration_vector, last_iterations.astype(np.int64)
        )

    return new_synced_iteration_vector


def sync_evaluation_process2(synced_time_vector, behavior_time_vector):

    status = 1
    diff_vector = (
        synced_time_vector - behavior_time_vector[: synced_time_vector.shape[0]]
    )
    num_iter = diff_vector.shape[0]

    # max_diff = max(diff_vector)
    median_general = np.median(diff_vector)

    num_div = 10
    median_diff_percent = np.empty([num_div])
    median_diff_abs = np.empty([num_div])
    for j in range(num_div):
        start_iter = int(j * num_iter / num_div)
        end_iter = int((j + 1) * num_iter / num_div)
        median_diff_percent[j] = (
            (np.median(diff_vector[start_iter:end_iter]) - median_general)
            * 100
            / median_general
        )
        median_diff_abs[j] = (
            np.median(diff_vector[start_iter:end_iter]) - median_general
        )

    if np.max(np.abs(median_diff_abs)) < 0.005:
        pass
    else:
        status = -1
        print(median_general)

    return status


def main_ephys_fix_sync_code(
    iter_start_idx, iter_times_idx, behavior_time, nidq_sampling_rate
):
    """The pipeline's fix path. It refuses (-1) whenever the detected counts differ from the log's.

    pipeline_sync calls it only after the counts failed, so there it always refuses: fixed_sync_status is never 1.
    Before, it replaced long runs of measured pulses with ViRMEn-borrowed times: on recording 888 its stored
    vectors drop 4,176 measured pulses for 40 missing ones, and on Ryan Cho's 2026-01-21 session it shifted three
    trials by an iteration (I8).
    """
    counts = assert_iteration_samples_count(iter_start_idx, behavior_time)
    if any(counts):
        return -1, dict(iter_start_idx=iter_start_idx, iter_times_idx=iter_times_idx)

    starts, times = [], []
    for i, original_times in enumerate(iter_times_idx):
        expected = behavior_time[i].flatten()
        synced, shifts, _ = get_shift_vector(original_times, expected)
        synced, _ = fix_shifted_sync_vector(synced, expected, shifts)
        synced, _ = complete_last_part_sync_vec(synced, expected)
        starts.append(
            fix_iter_vector(
                iter_start_idx[i], synced, original_times, nidq_sampling_rate
            )
        )
        times.append(synced)

    result = dict(iter_start_idx=_objects(starts), iter_times_idx=_objects(times))
    if any(assert_iteration_samples_count(result["iter_start_idx"], behavior_time)):
        return -1, result
    if any(
        sync_evaluation_process2(synced, expected.flatten()) != 1
        for synced, expected in zip(times, behavior_time, strict=True)
    ):
        return -1, result
    result["trial_start_idx"] = get_index_trial_vector_from_iteration(
        result["iter_start_idx"]
    )
    return 1, result


def _pulses_follow_log(edges, logged, rate):
    """Whether `edges` are the first pulses of a trial logged at `logged` (s), with none missing or extra between them.

    Single frames can't be compared: a pulse is often 10 ms off its logged time, and a stalled frame (~350 ms) lands
    one iteration later in the log than on the line. But that jitter doesn't add up, while a missing pulse moves every
    later one by a whole frame. So this compares the median offset of the first pulses with that of the last ones.
    On Ryan Cho's recordings the two differ by at most 0.1 frame with every pulse there, and by 1 with one missing.
    A pulse missing among the outermost few of either end isn't seen.
    """
    if edges.size < 3:
        return True
    offset = (edges - edges[0]) / rate - (logged[: edges.size] - logged[0])
    window = min(9, edges.size // 3)
    frame = np.median(np.diff(logged))
    # The first pulse is left out: it keeps its own delay to the trial's start.
    shift = np.median(offset[-window:]) - np.median(offset[1 : window + 1])
    return bool(abs(shift) < frame / 2)


def _is_truncated_final_trial(trial_line, iteration_line, rate, behavior_time):
    """Check that the last trial's pulses stop at the end of the recording."""
    starts, _ = get_idx_trial_start(trial_line)
    if starts.size != len(behavior_time):
        return False
    logged = np.asarray(behavior_time[-1], dtype=np.float64).ravel()
    counts = [np.size(times) for times in behavior_time]
    edges = _pulse_edges_by_trial(starts, iteration_line, rate, counts)[-1]
    if not 0 < edges.size < logged.size:
        return False
    intervals = np.diff(logged)
    if not np.all(np.isfinite(intervals) & (intervals > 0)):
        return False

    # Without its first pulse, a trial would look like a prefix that starts one iteration late. On Ryan Cho's
    # recordings the first pulse is at most 5.3 ms from the trial's, and the second at least 7.4 ms after it.
    if abs(edges[0] - (starts[-1] + 1)) / rate > 0.0065:
        return False
    if not _pulses_follow_log(edges, logged, rate):
        return False
    # The file has to end where the next pulse was due, give or take a frame of jitter.
    due = intervals[edges.size - 1] + np.median(intervals)
    return iteration_line.size <= edges[-1] + round(due * rate)


def pipeline_sync(trial_line, iteration_line, rate, behavior_time, mode=None):
    """BehaviorSync.make from the lines on: the regular path, the fix path if it fails, and the ViRMEn-borrowed vectors.

    `behavior_time` is an object array of each trial's `trial.time`, in session order, as the pipeline fetches it.
    """
    detected = get_iteration_sample_vector_from_digital_lines_pulses(
        trial_line, iteration_line, rate, behavior_time.shape[0], behavior_time, mode
    )
    trial_count_diff, big, small = assert_iteration_samples_count(
        detected["iter_start_idx"], behavior_time
    )
    n_detected = detected["iter_start_idx"].size
    n_trials = behavior_time.shape[0]
    if 0 < n_detected == n_trials - 1 and not (big or small):
        raise PermanentBehaviorSyncError(
            f"Only {n_detected} trial pulses for {n_trials} logged trials"
        )

    truncated = False
    if detected["mode"] == "pulse_signal":
        if not trial_count_diff and big + small == [n_trials - 1]:
            truncated = _is_truncated_final_trial(
                trial_line, iteration_line, rate, behavior_time
            )
        status = 1 if truncated or not (trial_count_diff or big or small) else -1
    else:
        status = evaluate_sync_process(
            trial_count_diff, big, small, behavior_time.shape[0]
        )
    iteration_dict = dict(detected)
    if status == 1:
        iteration_dict["trial_start_idx"] = get_index_trial_vector_from_iteration(
            iteration_dict["iter_start_idx"]
        )
    status_regular, status_fix = 1, 0
    if status < 1:
        status_regular = 0
        status_fix, iteration_dict = main_ephys_fix_sync_code(
            detected["iter_start_idx"], detected["iter_times_idx"], behavior_time, rate
        )
    if status_regular > 0 or status_fix > 0:
        trial_idx, iteration_idx = (
            iteration_dict["trial_start_idx"],
            iteration_dict["iter_start_idx"],
        )
    else:
        trial_idx, iteration_idx = np.zeros(0, dtype=np.int64), _objects([])
    virmen_trials, virmen_iterations = get_iteration_intertrial_from_virmen_time(
        trial_line, rate, behavior_time.shape[0], behavior_time
    )
    if truncated:
        # Keep the legacy estimate for the recorded prefix, without adding
        # logged iterations for which this file never recorded a pulse.
        prefix = virmen_iterations[-1][: iteration_idx[-1].size]
        virmen_iterations[-1] = prefix[prefix < iteration_line.size]
    return PipelineSync(
        trial_idx,
        iteration_idx,
        virmen_trials,
        virmen_iterations,
        status_regular,
        int(status_fix == 1),
        detected["mode"],
    )


def pipeline_index_lag(mode, rate):
    """Samples from a stored iteration index to the first sample of the edge it was found from: (first iteration, later ones).

    The first iteration's index is the trial line's diff index, one sample before its rising edge. In counter_bit0 mode a
    later index is the diff index within a window opened `mode_offsets` samples after the trial edge, but the pipeline
    adds the trial's start, not the window's, so the index lands that many samples early, plus one for the diff.
    """
    after, _ = mode_offsets(mode, rate)
    return 1, (1 + after) if mode == "counter_bit0" else 1


def curated_clusters_iteration_times(
    iteration_idx_vector, nidq_sampling_rate, total_samples
):
    """The iteration times CuratedClustersIteration digitizes spikes into, from the per-sample iteration vector.

    It expands the vectors to one value per NIDQ sample, then takes the samples where the value changes, by np.diff,
    so each time is the sample before the index, and the session's first iteration (after NaN) is dropped. Its spike
    times come from the element, `spike_times.npy / params.py sample_rate`.
    """
    _, iteration_index_nidq = get_full_vector_samples(
        [np.asarray(v, dtype=np.int64).ravel() for v in iteration_idx_vector],
        nidq_sampling_rate,
        total_samples,
    )
    ls = np.diff(iteration_index_nidq)
    ls[ls < 0] = 1
    ls[np.isnan(ls)] = 0
    return np.where(ls)[0] / nidq_sampling_rate

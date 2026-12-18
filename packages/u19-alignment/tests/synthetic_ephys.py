"""Synthetic SpikeGLX sync lines and sorter output folders with known answers. No network, no DB, no raw data."""

from pathlib import Path

import numpy as np

NIDQ_RATE = 5000.062709
IMEC_RATE = 30000.36957328386


def iteration_schedule(
    n_trials=12, iterations=(180, 260), period=0.012, gap=1.5, seed=0
):
    """Per trial (start, per-iteration times) on ViRMEn's elapsed clock, float32-rounded like a saved log."""
    rng = np.random.default_rng(seed)
    trials, start = [], 3.0
    for _ in range(n_trials):
        n = int(rng.integers(*iterations))
        steps = period + rng.uniform(-0.002, 0.004, n)
        times = np.concatenate(([0.0], np.cumsum(steps[:-1]))).astype(np.float32)
        trials.append((float(np.float32(start)), times))
        start += float(times[-1]) + period + gap
    return trials


def sync_word(
    trials,
    n_samples,
    rate=NIDQ_RATE,
    slope=1.0 + 4e-6,
    intercept=12.345,
    skip=(),
    sync_line=0,
    sync_phase=0.3,
    latency=0.0,
    trial_line=1,
    counter_lines=(2, 3, 4, 5, 6, 7),
    late=None,
):
    """A NIDQ digital word: the 1 Hz sync wave, a 5 ms trial pulse, and ViRMEn's iteration counter on its lines.

    Sync-stream seconds = slope * elapsed + intercept (+ latency). The counter restarts at 1 with each trial, as on the
    real rigs, and holds its value between trials. An iteration in `skip`, given as (trial index, iteration index), sends
    nothing, so the counter jumps over it. `late` maps (trial index, iteration index) to extra seconds before that
    iteration's output changes, as when a pulse misses a display frame. Returns (word, true edge sample per trial and iteration, -1 if skipped).
    """
    word = np.zeros(n_samples, dtype=np.uint16)
    seconds = np.arange(n_samples) / rate
    word |= (((seconds - sync_phase) % 1.0) < 0.5).astype(np.uint16) << sync_line
    counter = np.zeros(n_samples, dtype=np.int64)
    edges = []
    skip = set(skip)
    for t, (start, times) in enumerate(trials):
        delay = np.array([(late or {}).get((t, i), 0.0) for i in range(times.size)])
        at = np.ceil(
            (slope * (start + times.astype("float64")) + intercept + latency + delay)
            * rate
        ).astype(np.int64)  # the first sample at or after the change
        trial_edges = np.where([(t, i) not in skip for i in range(times.size)], at, -1)
        edges.append(trial_edges)
        word[at[0] : at[0] + int(0.005 * rate)] |= np.uint16(1 << trial_line)
        for i, sample in enumerate(at):
            if (t, i) not in skip:
                counter[sample:] = i + 1
    for bit, line in enumerate(counter_lines):
        word |= ((counter >> bit) & 1).astype(np.uint16) << line
    return word, edges


def write_spikeglx(folder, name, columns, meta):
    """Write int16 columns as a SpikeGLX .bin with a .meta holding `meta` plus the size fields."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    data = np.ascontiguousarray(np.stack(columns, axis=1).astype("<i2"))
    path = folder / f"{name}.bin"
    data.tofile(path)
    rate = float(
        meta.get("niSampRate") or meta.get("imSampRate") or meta.get("obSampRate")
    )
    full = dict(
        meta,
        nSavedChans=str(data.shape[1]),
        fileSizeBytes=str(data.nbytes),
        fileTimeSecs=repr(data.shape[0] / rate),
    )
    path.with_suffix(".meta").write_text(
        "".join(f"{key}={value}\n" for key, value in full.items())
    )
    return path


def nidq_meta(rate=NIDQ_RATE, first_sample=1000):
    """The keys of a real NIDQ meta file (S3's, 2024), with this file's rate and start."""
    return {
        "acqMnMaXaDw": "0,0,0,1",
        "appVersion": "20231207",
        "fileCreateTime": "2024-07-27T13:59:44",
        "fileName": "D:/run_g0/run_g0_t0.nidq.bin",
        "firstSample": str(first_sample),
        "gateMode": "Immediate",
        "nSavedChans": "1",
        "niAiRangeMax": "5",
        "niAiRangeMin": "-5",
        "niAiTermination": "Default",
        "niClockLine1": "Internal",
        "niClockSource": "PXI1Slot4_13ch_Int : 5000.000000",
        "niDev1": "PXI1Slot4",
        "niDev1ProductName": "PXIe-6341",
        "niMAChans1": "",
        "niMAGain": "1",
        "niMNChans1": "",
        "niMNGain": "200",
        "niMaxInt": "32768",
        "niMuxFactor": "32",
        "niSampRate": repr(rate),
        "niStartEnable": "false",
        "niXAChans1": "",
        "niXDBytes1": "1",
        "niXDChans1": "0:7",
        "snsMnMaXaDw": "0,0,0,1",
        "snsSaveChanSubset": "all",
        "syncNiChan": "0",
        "syncNiChanType": "0",
        "syncNiThresh": "1.1",
        "syncSourceIdx": "3",
        "syncSourcePeriod": "1",
        "trigMode": "Immediate",
        "typeImEnabled": "2",
        "typeNiEnabled": "1",
        "typeObEnabled": "0",
        "typeThis": "nidq",
        "userNotes": "",
        "~snsChanMap": "(0,0,32,0,1)(XD0;0:0)",
        "~snsShankMap": "(1,2,0)",
    }

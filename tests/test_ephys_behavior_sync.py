"""DB-free coverage of the file loader and sync calls used by BehaviorSync.make."""

import os
from pathlib import Path

import numpy as np
import pytest
from scipy.io import loadmat
from u19_alignment.ephys.clock import (
    behavior_timestamps,
    iteration_edges,
    iteration_times,
    probe_sync,
)
from u19_alignment.ephys.pulses import get_idx_trial_start, rising_edges

from u19_pipeline.utils import ephys_utils
from u19_pipeline.utils.DemoReadSGLXData import readSGLX


def _write_stream(tmp_path, name, samples, meta):
    path = tmp_path / name
    samples.astype("<i2").tofile(path)
    meta = dict(meta, nSavedChans=samples.shape[1], fileSizeBytes=samples.nbytes)
    path.with_suffix(".meta").write_text("".join(f"{k}={v}\n" for k, v in meta.items()))
    return path


def test_classic_nidq_behavior_sync(tmp_path):
    rate = 5000
    word = np.zeros(3000, dtype=np.int16)
    starts = [400, 1500]
    for start in starts:
        word[start : start + 25] |= 1 << 1
        word[start:] &= ~(1 << 2)
        for i in range(6):
            edge = start + i * 60
            if i % 2 == 0:
                word[edge : edge + 60] |= 1 << 2
    path = _write_stream(
        tmp_path,
        "classic.nidq.bin",
        word[:, None],
        {
            "typeThis": "nidq",
            "niSampRate": rate,
            "fileTimeSecs": word.size / rate,
            "snsMnMaXaDw": "0,0,0,1",
            "niXDChans1": "0:7",
        },
    )
    meta, rate = ephys_utils.read_nidq_meta_samp_rate(path)
    trial, iteration = ephys_utils.load_trial_iteration_signals(path, meta)
    raw = readSGLX.makeMemMapRaw(path, meta)
    legacy = readSGLX.ExtractDigital(raw, 0, word.size - 1, 0, [1, 2], meta)
    np.testing.assert_array_equal([trial, iteration], legacy)

    behavior = np.empty(len(starts), dtype=object)
    behavior[:] = [np.arange(6) * (60 / rate)] * len(starts)
    result = ephys_utils.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.mode, result.regular_sync_status, result.fixed_sync_status) == (
        "counter_bit0",
        1,
        0,
    )
    np.testing.assert_array_equal(result.trial_idx_vector, np.array(starts) - 1)
    assert (
        result.iteration_idx_vector.shape
        == result.iteration_idx_vector_from_virmen.shape
        == (2,)
    )
    for start, indices in zip(starts, result.iteration_idx_vector, strict=True):
        np.testing.assert_array_equal(
            indices, [start - 1, *(start + np.arange(1, 6) * 60 - 6)]
        )


def test_onebox_analog_first_iteration_leads_trial_by_4_65_ms(tmp_path):
    rate = 20_000
    raw = np.zeros((6000, 4), dtype=np.int16)
    starts = [1000, 3500]
    expected = []
    for start in starts:
        raw[start : start + 110, 1] = 30000
        edges = start + np.array([-93, 350, 700, 1050])
        expected.append(edges)
        for edge in edges:
            raw[edge : edge + 50, 2] = 30000
    raw[20:25, 3] = 64
    path = _write_stream(
        tmp_path,
        "analog.obx.bin",
        raw,
        {
            "typeThis": "obx",
            "obSampRate": rate,
            "fileTimeSecs": 0.3,
            "snsXaDwSy": "3,0,1",
            "obAiRangeMax": 5,
            "obMaxInt": 32768,
        },
    )
    meta, rate = ephys_utils.read_nidq_meta_samp_rate(path)
    trial, iteration = ephys_utils.load_trial_iteration_signals(path, meta)
    overridden = ephys_utils.load_trial_iteration_signals(
        path, meta, source="analog", channels=(2, 1), threshold_volts=4
    )
    np.testing.assert_array_equal(overridden, [iteration, trial])
    np.testing.assert_array_equal(
        ephys_utils.read_sync_wave_edges(path, meta, chunk_samples=20), [20]
    )
    behavior = np.empty(2, dtype=object)
    behavior[:] = [np.arange(4) * 0.0175] * 2
    result = ephys_utils.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.mode, result.regular_sync_status, result.fixed_sync_status) == (
        "pulse_signal",
        1,
        0,
    )
    assert result.iteration_idx_vector.shape == (2,)
    found = ephys_utils.pulse_iteration_edges(trial, iteration, rate)
    np.testing.assert_array_equal(found, expected)
    for start, found, indices in zip(
        starts, expected, result.iteration_idx_vector, strict=True
    ):
        np.testing.assert_array_equal(indices, [start - 1, *(found[1:] - 1)])

    # A misplaced/missing pulse may never be replaced and marked pulse-synced.
    iteration[expected[0][1] : expected[0][1] + 50] = 0
    result = ephys_utils.pipeline_sync(
        trial, iteration, rate, behavior, mode="pulse_signal"
    )
    assert (result.regular_sync_status, result.fixed_sync_status) == (0, -1)
    assert result.iteration_idx_vector.size == 0


def test_ryan_onebox_reference_session():
    session_env = os.getenv("U19_EPHYS_RYAN_SESSION")
    if not session_env:
        pytest.skip(
            "Set U19_EPHYS_RYAN_SESSION to Ryan's catgt_TowersTask_g0 directory"
        )
    h5py = pytest.importorskip("h5py")
    session = Path(session_env)
    obx = next(session.glob("*.obx.bin"))
    meta, rate = ephys_utils.read_nidq_meta_samp_rate(obx)
    trial, iteration = ephys_utils.load_trial_iteration_signals(obx, meta)
    assert (rising_edges(trial).size, rising_edges(iteration).size) == (286, 218488)

    logs = sorted(
        p
        for folder in (session.parent, session.parent.parent)
        for p in folder.glob("PoissonBlocks*.mat")
    )
    assert len(logs) == 1
    log = loadmat(
        logs[0], squeeze_me=True, struct_as_record=False, variable_names=["log"]
    )["log"]
    logged = [
        np.atleast_1d(item.time)
        for block in np.atleast_1d(log.block)
        for item in np.atleast_1d(block.trial)
    ]
    behavior = np.empty(len(logged), dtype=object)
    behavior[:] = logged
    expected = [len(times) for times in logged]
    result = ephys_utils.pipeline_sync(trial, iteration, rate, behavior)
    assert (result.mode, result.regular_sync_status, result.fixed_sync_status) == (
        "pulse_signal",
        1,
        0,
    )
    assert [len(indices) for indices in result.iteration_idx_vector] == expected
    measured = ephys_utils.pulse_iteration_edges(trial, iteration, rate)
    np.testing.assert_array_equal(np.concatenate(measured), rising_edges(iteration))

    obx_edges = ephys_utils.read_sync_wave_edges(obx, meta)
    ap_path = next(session.glob("*tcat.imec0.ap.bin"))
    ap_meta, ap_rate = ephys_utils.read_nidq_meta_samp_rate(ap_path)
    catgt = next(session.glob("*tcat.imec0.ap.xd_384_6_500.txt"))
    ap_edges = np.rint(np.loadtxt(catgt) * ap_rate).astype(np.int64)
    # Cross-check the CatGT sidecar's bit-6 convention against the tcat AP.
    prefix_samples = round(4 * ap_rate)
    prefix_meta = dict(
        ap_meta, fileSizeBytes=2 * prefix_samples * int(ap_meta["nSavedChans"])
    )
    np.testing.assert_array_equal(
        ephys_utils.read_sync_wave_edges(ap_path, prefix_meta),
        ap_edges[ap_edges < prefix_samples],
    )
    # The one method (I36), as the converter runs it: the piecewise sync map, and each iteration at its own pulse.
    fit = probe_sync(
        ap_edges,
        ap_rate,
        int(ap_meta["firstSample"]),
        obx_edges,
        rate,
        int(meta["firstSample"]),
    )
    drift_ppm = fit.rate_difference_ppm
    assert (ap_edges.size, obx_edges.size, fit.n_edges) == (4402, 4403, 4402)
    # I38: negative, the probe's clock runs fast against the OneBox (20.35 ms ahead at the end).
    assert drift_ppm == pytest.approx(-4.656, abs=0.005)
    assert fit.residual_us["max"] < 60
    assert fit.linear_residual_us["max"] > 250

    edges = iteration_edges(
        result.iteration_idx_vector, trial, iteration, result.mode, rate
    )
    np.testing.assert_array_equal(np.concatenate(edges), rising_edges(iteration))
    seconds = iteration_times(result.iteration_idx_vector, edges, rate)
    times = behavior_timestamps([fit.to_probe(t) for t in seconds], expected)
    assert times.size == 218488 and np.all(np.diff(times) > 0)
    with h5py.File(session / "SpikeBehavTSs.mat", "r") as handle:
        ryan = np.asarray(handle["itertime_sess"]).ravel()
        np.testing.assert_array_equal(
            np.asarray(handle["trial_sess"]).ravel(),
            np.repeat(np.arange(1, 287), expected),
        )
        np.testing.assert_array_equal(
            np.asarray(handle["iter_sess"]).ravel(),
            np.concatenate([np.arange(1, n + 1) for n in expected]),
        )
    errors_ms = (ryan - times) * 1000
    early, late = (
        np.median(errors_ms[ryan < 600]),
        np.median(errors_ms[ryan > ryan[-2] - 600]),
    )
    print(
        f"Ryan trials={len(expected)} iterations={times.size} drift={drift_ppm:.4f} ppm"
    )
    print(
        f"Map residual std/max (us)={fit.residual_us['std']:.3f}/{fit.residual_us['max']:.3f}; "
        f"one line {fit.linear_residual_us['std']:.3f}/{fit.linear_residual_us['max']:.3f}"
    )
    print(
        f"Ryan minus pulse-to-imec (ms), min/p1/p50/p99/max={np.percentile(errors_ms, [0, 1, 50, 99, 100])}"
    )
    print(
        f"Early/late median (ms)={early:.3f}/{late:.3f}; |error| > 20 ms: {np.count_nonzero(np.abs(errors_ms) > 20)}"
    )
    print(
        "Ryan minus pulse-to-imec excluding the final iteration (ms), min/p1/p50/p99/max="
        f"{np.percentile(errors_ms[:-1], [0, 1, 50, 99, 100])}"
    )
    assert early == pytest.approx(3.90, abs=0.15)
    assert late == pytest.approx(-5.84, abs=0.15)
    assert errors_ms[:-1].min() == pytest.approx(-672, abs=1)
    assert errors_ms[-1] == pytest.approx(-21196, abs=2)


def test_real_nidq_matches_readsglx():
    binary_env = os.getenv("U19_EPHYS_NIDQ_BIN")
    if not binary_env:
        pytest.skip("Set U19_EPHYS_NIDQ_BIN to a classic NIDQ binary")
    path = Path(binary_env)
    meta, rate = ephys_utils.read_nidq_meta_samp_rate(path)
    trial, iteration = ephys_utils.load_trial_iteration_signals(path, meta)
    starts, _ = get_idx_trial_start(trial)
    assert starts.size > 0
    first = max(0, int(starts[0] - rate))
    last = min(trial.size - 1, first + int(10 * rate))
    raw = readSGLX.makeMemMapRaw(path, meta)
    legacy = readSGLX.ExtractDigital(raw, first, last, 0, [1, 2], meta)
    np.testing.assert_array_equal(
        [trial[first : last + 1], iteration[first : last + 1]], legacy
    )
    assert np.count_nonzero(legacy[0]) > 0
    assert np.count_nonzero(legacy[1]) > 0
    print(
        f"Real NIDQ matched readSGLX over {last - first + 1} samples; {starts.size} trial pulses"
    )

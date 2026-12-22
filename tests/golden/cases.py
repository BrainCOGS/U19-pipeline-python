"""Synthetic imaging sessions for the MATLAB sync goldens.

Each case is a ViRMEn-like behavior session (blocks of trials, irregular iteration steps, the end-of-trial
packet 300 ms late, a 1 s pause between blocks) imaged by one or more ScanImage acquisitions. ``build`` writes
its TIFFs and its behavior log (``log.mat``); ``make_imaging_golden.m`` runs the production MATLAB sync on them
and ``build_goldens.py`` stores the result under ``data/``. The cases are deterministic: rebuilding them must
give the same TIFF headers, which the getSyncInfo golden checks.

Clocks: behavior time ``s`` runs from the first iteration (s = 0). The imaging clock is ``s * (1 + DRIFT)``,
with zero at wall time ``EPOCH``; an acquisition starting at imaging time ``g0`` has epoch ``EPOCH + g0``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
from scipy.io import savemat

from .synthetic_tiff import FRAME_PERIOD, write_acquisition

EPOCH = datetime(2026, 7, 15, 11, 59, 50)  # noqa: DTZ001 - source and legacy fields are timezone-naive
DRIFT = 5e-6  # imaging clock runs 5 ppm fast, as measured on the ef932 sample
LATE = 0.3  # the end-of-trial packet reaches ScanImage this late
BLOCK_PAUSE = 1.0  # no iterations, so no packets, between blocks
FRAMES_PER_FILE = 100


def iteration_steps(n):
    """Deterministic irregular steps, 17-25 ms: some frames get two packets, some none."""
    k = np.arange(n)
    return 0.017 + 0.008 * ((k * 7919) % 13) / 12


@dataclass(frozen=True)
class Case:
    name: str
    doc: str
    trials: tuple  # iterations per trial, one tuple per block
    acquisitions: tuple  # (start, stop) per acquisition; see Schedule.at
    aborted: int = 0  # packets of an extra, unlogged trial after the last one
    gap: tuple | None = None  # (start, stop): packets in this window are lost
    stray: tuple = ()  # (when, (block, trial, iteration)): a packet that becomes its frame's first


class Schedule:
    """The behavior session of a case: logged trials and every packet ViRMEn sends."""

    def __init__(self, case):
        self.blocks = []  # per block: dict(start_s, trials=[dict(start, time)])
        self.packets = []  # (s, (block, trial, iteration))
        s = 0.0
        for b, block in enumerate(case.trials, start=1):
            if b > 1:
                s += BLOCK_PAUSE
            trials = []
            self.blocks.append({"start_s": s, "trials": trials})
            for t, n in enumerate(block, start=1):
                s = self._trial(s, b, t, n, trials)
        if case.aborted:
            self._trial(
                s,
                len(case.trials),
                len(case.trials[-1]) + 1,
                case.aborted,
                None,
                end=False,
            )
        self.end = max(p[0] for p in self.packets)

    def _trial(self, s, b, t, n, trials, end=True):
        steps = iteration_steps(n)
        time = np.concatenate(([0.0], np.cumsum(steps[:-1])))
        for i, ti in enumerate(time, start=1):
            late = LATE if (end and i == n) else 0.0
            self.packets.append((s + ti + late, (b, t, i)))
        if trials is not None:
            trials.append({"start": s, "time": time, "duration": time[-1] + LATE})
        return s + time[-1] + LATE + steps[-1]

    def at(self, spec):
        """Behavior time of ``spec``: a number; ("trial", b, t, frac) of the way from the trial's first to its
        last iteration; ("pause", b, frac) of the way through the pause after block b; ("end", dt) after the
        last packet."""
        if not isinstance(spec, tuple):
            return float(spec)
        if spec[0] == "trial":
            _, b, t, frac = spec
            trial = self.blocks[b - 1]["trials"][t - 1]
            return trial["start"] + frac * trial["time"][-1]
        if spec[0] == "pause":
            _, b, frac = spec
            last = self.blocks[b - 1]["trials"][-1]
            end = last["start"] + last["time"][-1] + LATE
            return end + frac * (self.blocks[b]["start_s"] - end)
        if spec[0] == "end":
            return self.end + spec[1]
        raise ValueError(spec)


def imaging_time(s):
    return s * (1 + DRIFT)


def matlab_epoch(when):
    return f"[{when.year} {when.month:2d} {when.day:2d} {when.hour:2d} {when.minute:2d} {when.second + when.microsecond / 1e6:6.3f}]"


def datevec(when):
    return np.array(
        [
            [
                when.year,
                when.month,
                when.day,
                when.hour,
                when.minute,
                when.second + when.microsecond / 1e6,
            ]
        ]
    )


def _struct_array(records):
    fields = list(records[0])
    array = np.empty((1, len(records)), dtype=[(name, "O") for name in fields])
    for j, record in enumerate(records):
        for name in fields:
            array[0, j][name] = record[name]
    return array


def write_log(path, schedule):
    blocks = []
    for block in schedule.blocks:
        trials = [
            {
                "start": trial["start"],
                "time": trial["time"].reshape(-1, 1),
                "duration": trial["duration"],
                "trialType": 1.0,
                "choice": 1.0,
            }
            for trial in block["trials"]
        ]
        start = EPOCH + timedelta(seconds=round(imaging_time(block["start_s"]), 3))
        blocks.append({"start": datevec(start), "trial": _struct_array(trials)})
    savemat(path, {"log": {"block": _struct_array(blocks)}})


def build(case, folder):
    """Write the case's TIFFs and log.mat into ``folder``; return (TIFF paths in file order, log path)."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    schedule = Schedule(case)
    packets = list(schedule.packets)
    if case.gap:
        lo, hi = (schedule.at(x) for x in case.gap)
        packets = [p for p in packets if not lo <= p[0] < hi]
    stray = [(schedule.at(when), values) for when, values in case.stray]

    paths = []
    for acquisition, (start, stop) in enumerate(case.acquisitions, start=1):
        g0 = round(imaging_time(schedule.at(start)), 3)  # epochs carry milliseconds
        g1 = imaging_time(schedule.at(stop))
        n_frames = math.floor((g1 - g0) / FRAME_PERIOD)
        times = [k * FRAME_PERIOD for k in range(n_frames)]
        by_frame = {}
        for s, values in packets:
            g = imaging_time(s) - g0
            frame = math.floor(g / FRAME_PERIOD) + 1
            if 1 <= frame <= n_frames:
                by_frame.setdefault(frame, []).append((g, values))
        for s, values in stray:
            g = imaging_time(s) - g0
            frame = math.floor(g / FRAME_PERIOD) + 1
            if 1 <= frame <= n_frames:
                by_frame.setdefault(frame, []).insert(0, (g, values))
        epoch = matlab_epoch(EPOCH + timedelta(seconds=g0))
        paths += write_acquisition(
            folder,
            times,
            epoch=epoch,
            acquisition=acquisition,
            frames_per_file=FRAMES_PER_FILE,
            packets=by_frame,
        )
    log = folder / "log.mat"
    write_log(log, schedule)
    return paths, log


FOUR_THREE = ((40,) * 4, (40,) * 3)

CASES = {
    case.name: case
    for case in [
        Case(
            "whole_session",
            "Imaging covers the whole session, with lead and trail frames.",
            FOUR_THREE,
            ((-0.6, ("end", 0.6)),),
        ),
        Case(
            "start_mid_trial",
            "Imaging starts halfway through block 1 trial 2.",
            FOUR_THREE,
            ((("trial", 1, 2, 0.5), ("end", 0.6)),),
        ),
        Case(
            "stop_mid_trial",
            "Imaging stops 40% into block 2 trial 1; later trials are not imaged.",
            FOUR_THREE,
            ((-0.6, ("trial", 2, 1, 0.4)),),
        ),
        Case(
            "restart_mid_trial",
            "Acquisition 1 stops in block 1 trial 2; acquisition 2 starts in trial 3.",
            FOUR_THREE,
            ((-0.6, ("trial", 1, 2, 0.6)), (("trial", 1, 3, 0.4), ("end", 0.6))),
        ),
        Case(
            "restart_between_blocks",
            "Acquisition 1 stops and acquisition 2 starts in the pause between "
            "blocks, so acquisition 2 opens with frames without packets (D8, D9).",
            FOUR_THREE,
            ((-0.6, ("pause", 1, 0.3)), (("pause", 1, 0.6), ("end", 0.6))),
        ),
        Case(
            "only_partial_trial",
            "One short acquisition inside block 1 trial 2: nothing is fully imaged.",
            FOUR_THREE,
            ((("trial", 1, 2, 0.2), ("trial", 1, 2, 0.7)),),
        ),
        Case(
            "aborted_last_trial",
            "Packets of a trial the log does not have (aborted) follow the last trial.",
            FOUR_THREE,
            ((-0.6, ("end", 0.6)),),
            aborted=15,
        ),
        Case(
            "packet_gap",
            "Packets are lost for about 2.5 s inside trial 2 (a gap over 2 s).",
            ((150, 150, 150),),
            ((-0.6, ("end", 0.6)),),
            gap=(("trial", 1, 2, 0.1), ("trial", 1, 2, 0.9)),
        ),
        Case(
            "stray_packet",
            "One frame in trial 3 carries a packet of trial 2, so trials 2 and 3 each have "
            "two label runs (D10).",
            ((40,) * 5,),
            ((-0.6, ("end", 0.6)),),
            stray=((("trial", 1, 3, 0.5), (1, 2, 5)),),
        ),
    ]
}


def tfi_session(lead=30, trail=30, n_iter=50, n_trials=5, dt=0.02):
    """Per-frame vectors of TestTrialFullyImaged.session: one frame per iteration, equal clocks."""
    behav = np.arange(n_iter * n_trials) * dt
    return {
        "iterTime": np.arange(n_iter) * dt,
        "frameTime": np.concatenate(
            [np.arange(-lead, 0) * dt, behav, behav[-1] + np.arange(1, trail + 1) * dt]
        ),
        "syncTime": np.concatenate(
            [np.full(lead, np.nan), behav, np.full(trail, np.nan)]
        ),
        "trial": np.concatenate(
            [
                np.zeros(lead),
                np.repeat(np.arange(1, n_trials + 1), n_iter),
                np.zeros(trail),
            ]
        ),
        "iter": np.concatenate(
            [
                np.zeros(lead),
                np.tile(np.arange(1, n_iter + 1), n_trials),
                np.zeros(trail),
            ]
        ),
        "acq": np.ones(lead + n_iter * n_trials + trail),
    }


def _tfi_case(name, doc, s, trial, extra=0):
    """trialFullyImaged inputs for ``trial`` of session ``s``; ``extra`` more frames after the trial's own."""
    frames = np.flatnonzero(s["trial"] == trial)
    frames = (
        np.arange(frames[0], frames[-1] + 1 + extra) + 1
    )  # 1-based, as MATLAB takes them
    return {
        "name": name,
        "doc": doc,
        "iterTime": s["iterTime"],
        "frames": frames.astype(float),
        "frameTime": s["frameTime"],
        "syncTime": s["syncTime"],
        "syncIter": s["iter"],
        "frameAcq": s["acq"],
        "framePeriod": 0.02,
    }


def function_cases():
    """trialFullyImaged on hand-built vectors, to pin the rule apart from the label code."""
    whole = tfi_session()
    restart = tfi_session()
    # acquisition 2 starts right after trial 3; its first 3 frames have no packet
    after = np.flatnonzero(restart["trial"] == 3)[-1] + 1
    restart["acq"][after:] = 2
    restart["syncTime"][after : after + 3] = np.nan
    return [
        _tfi_case("whole_trial", "A trial imaged from end to end.", whole, 3),
        _tfi_case(
            "packetless_frames_of_next_acquisition",
            "The trial's frames run on into 3 packet-less frames of acquisition 2, as MATLAB's forward-fill "
            "across acquisitions labels them (D9).",
            restart,
            3,
            extra=3,
        ),
    ]

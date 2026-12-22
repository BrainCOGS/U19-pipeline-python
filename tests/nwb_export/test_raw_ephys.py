"""Raw ephys data without sorted units, converted for real from a small synthetic run."""

from pathlib import Path

import numpy as np
import pytest

from u19_pipeline.nwb_export import source_request

h5py = pytest.importorskip("h5py")

pytestmark = pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")


NIDQ_RATE, IMEC_RATE = 5000.0, 3000.0
OFFSET = 2.5  # The recording starts this many seconds before ViRMEn.
PART = "PRB_1_4_0480_1"


def one(value, dtype="float64"):
    return np.array([[value]], dtype=dtype)


def trials(count: int = 3, iterations: int = 70) -> list[tuple[float, np.ndarray]]:
    """Each trial's start, and the times of its iterations after it (s)."""
    times = (np.arange(iterations) * 0.016).astype("float32")
    return [(3.0 + 2.0 * number, times) for number in range(count)]


def decoded_log(schedule) -> dict:
    """The log as the converter's loader returns it, with the fields it needs."""
    from tank_lab_to_nwb.virmen.loader import Enum, FunctionHandle  # type: ignore[ty:import-not-found]  # NWB extra.

    left = Enum("L", 1)
    logged = [
        {
            "start": one(start, "float32"),
            "duration": one(times[-1], "float32"),
            "time": times.reshape(-1, 1),
            "position": np.zeros((times.size, 3), "float32"),
            "velocity": np.zeros((times.size, 3), "float32"),
            "collision": np.zeros((times.size, 1), bool),
            "sensorDots": np.zeros((times.size, 5), "int16"),
            "iterations": one(times.size, "float32"),
            "viStart": one(2, "uint32"),
            "choice": left,
            "trialType": left,
            "trialID": one(1, "float32"),
        }
        for start, times in schedule
    ]
    block = {
        "start": np.array([[2026, 7, 15, 12, 0, 3.0]]),
        "duration": one(10),
        "mazeID": one(1),
        "mainMazeID": one(1),
        "firstTrial": one(1),
        "trial": logged,
    }
    return {
        "session": {
            "start": np.array([[2026, 7, 15, 11, 59, 50.0]]),
            "end": np.array([[2026, 7, 15, 12, 1, 30.0]]),
        },
        "animal": {"name": "mouse_1", "protocol": FunctionHandle("protocol")},
        "version": {
            "name": "world",
            "code": FunctionHandle("experiment"),
            "rig": {"rig": "rig-1"},
            "mazes": [{"world": one(1)}],
        },
        "block": [block],
        "numTrials": one(len(logged)),
        "currentIt": one(0),
        "label": "T",
    }


def _write(path: Path, columns: list, rate: float, meta: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = np.stack(columns, axis=1).astype("<i2")
    data.tofile(path)
    meta = {
        "appVersion": "20231207",
        "fileCreateTime": "2026-07-15T11:59:50",
        "fileName": f"D:/{path.name}",
        "gateMode": "Immediate",
        "trigMode": "Immediate",
        "syncSourcePeriod": "1",
        "nSavedChans": data.shape[1],
        "fileSizeBytes": data.nbytes,
        "fileTimeSecs": len(data) / rate,
        "firstSample": 0,
        **meta,
    }
    text = "".join(f"{key}={value}\n" for key, value in meta.items())
    path.with_suffix(".meta").write_text(text)


def _pulses(count: int, rate: float) -> np.ndarray:
    """The 1 Hz wave that every SpikeGLX file records."""
    return (((np.arange(count) / rate - 0.3) % 1.0) < 0.5).astype("int16")


def write_recording(folder: Path, schedule, skip: tuple) -> Path:
    """A run with one probe and a NIDQ file. ViRMEn's iteration counter lacks the (trial, iteration) in ``skip``."""
    seconds = OFFSET + schedule[-1][0] + float(schedule[-1][1][-1]) + 3.0
    count = int(seconds * NIDQ_RATE)
    word, counter = _pulses(count, NIDQ_RATE), np.zeros(count, "int16")
    for trial, (start, times) in enumerate(schedule):
        at = np.ceil((OFFSET + start + times.astype("float64")) * NIDQ_RATE).astype(int)
        word[at[0] : at[0] + 25] |= 1 << 1
        for number, sample in enumerate(at):
            if (trial, number) not in skip:
                counter[sample:] = (number + 1) % 64
    _write(
        folder / "run_g0_t0.nidq.bin",
        [word | counter << 2],
        NIDQ_RATE,
        {
            "typeThis": "nidq",
            "niSampRate": NIDQ_RATE,
            "snsMnMaXaDw": "0,0,0,1",
            "acqMnMaXaDw": "0,0,0,1",
            "snsSaveChanSubset": "all",
            "niXDBytes1": "1",
            "niXDChans1": "0:7",
            "niMNGain": "200",
            "niMAGain": "1",
            "niAiRangeMax": "5",
            "niAiRangeMin": "-5",
            "niMaxInt": "32768",
            "syncNiChan": "0",
            "syncNiChanType": "0",
            "~snsChanMap": "(0,0,32,0,1)(XD0;0:0)",
        },
    )
    count = int((seconds - 1) * IMEC_RATE)
    channels = range(384)
    _write(
        folder / "run_g0_imec0/run_g0_t0.imec0.ap.bin",
        [np.full(count, 7, "int16")] * 384 + [_pulses(count, IMEC_RATE) << 6],
        IMEC_RATE,
        {
            "typeThis": "imec",
            "imSampRate": IMEC_RATE,
            "acqApLfSy": "384,384,1",
            "snsApLfSy": "384,0,1",
            "snsSaveChanSubset": "0:383,768",
            "imAiRangeMax": "0.6",
            "imAiRangeMin": "-0.6",
            "imMaxInt": "512",
            "imChan0apGain": "500",
            "imDatPrb_pn": PART,
            "imDatPrb_type": "0",
            "imDatPrb_sn": "1",
            "imDatPrb_port": "1",
            "imDatPrb_slot": "2",
            "~imroTbl": "(0,384)"
            + "".join(f"({channel} 0 0 500 125 1)" for channel in channels),
            "~snsChanMap": "(384,384,1)"
            + "".join(f"(AP{n};{n}:{n})" for n in channels)
            + "(SY0;768:384)",
            "~snsGeomMap": f"({PART},1,0,70)"
            + "".join(
                f"(0:{(27, 59, 11, 43)[n % 4]}:{n // 2 * 20}:1)" for n in channels
            ),
        },
    )
    return folder


@pytest.fixture
def convert(tmp_path, monkeypatch):
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    from tank_lab_to_nwb.ephys import session  # type: ignore[ty:import-not-found]  # NWB extra.

    monkeypatch.setenv("TANK_EPHYS_LINK_ROOT", str(tmp_path / "links"))
    schedule, real = trials(), session.build_session_sync

    def build(raw, _log, **options):
        return real(raw, decoded_log(schedule), file="log.mat", **options)

    monkeypatch.setattr(session, "build_session_sync", build)

    def run(skip=()):
        sources = source_request.Sources(
            behavior=tmp_path / "log.mat",
            modality="electrophysiology",
            recording=write_recording(tmp_path / "run_g0", schedule, skip),
            tiffs=[],
            raw=("ap",),
        )
        output = tmp_path / "out" / "1.nwb"
        source_request.convert_sources(sources, output, metadata={}, session_date=None)
        return output

    return run


def test_the_file_says_where_each_iterations_time_comes_from(convert):
    with h5py.File(convert(skip={(1, 20), (2, 33)})) as file:
        assert "acquisition/ElectricalSeriesAPImec0" in file and "units" not in file
        corrections = file["scratch/provisional_corrections/what"].asstr()[()]
        assert "ephys_iteration_edges" in corrections[0]
        table = file["processing/ecephys/ephys_iteration_edges"]
        estimated = table["time_source"].asstr()[()] != "measured pulse"
        assert table["trial"][()][estimated].tolist() == [2, 3]
        assert table["iteration"][()][estimated].tolist() == [21, 34]
        assert (table["possible_error"][()][estimated] > 0).all()
        assert "processing/ecephys/ephys_sync_alignment" in file


def test_a_complete_recording_has_the_same_tables(convert):
    with h5py.File(convert()) as file:
        table = file["processing/ecephys/ephys_iteration_edges"]
        assert table["time"].shape == (210,) and "time_source" not in table
        assert "scratch/provisional_corrections" not in file


def test_the_stored_iteration_times_are_checked(convert, monkeypatch):
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    from tank_lab_to_nwb.ephys import verify  # type: ignore[ty:import-not-found]  # NWB extra.

    def differ(*_):
        raise verify.RoundTripError("the times differ")

    monkeypatch.setattr(verify, "_check_estimates", differ)
    with pytest.raises(verify.RoundTripError, match="the times differ"):
        convert()

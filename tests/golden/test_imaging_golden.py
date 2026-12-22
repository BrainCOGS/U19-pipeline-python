"""The Python imaging<->behavior sync against goldens from the production MATLAB code.

``data/<case>.npz`` holds what U19-pipeline-matlab's getSyncInfo and SyncImagingBehavior (with PR #72's
trialFullyImaged) computed for the synthetic sessions of ``cases.py``; ``build_goldens.py`` makes them. Each of
the eight SyncImagingBehavior fields must match exactly. Known differences are ``xfail(strict=True)``, each with
a reason below that says what differs and why it is kept: when one is fixed, its xfail fails and must go. Goldens for real sessions are read from ``$U19_SYNC_GOLDEN_DIR`` when it is set.

Every call into the Python sync goes through ``adapter.py``, so moving the code (to ``u19_alignment``)
changes only that file.
"""

from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pytest

from . import cases
from .adapter import (
    FIELDS,
    FRAME_FIELDS,
    SPAN_FIELDS,
    python_header,
    python_sync,
    python_trial_fully_imaged,
)

DATA = Path(__file__).resolve().parent / "data"

# ---- goldens -------------------------------------------------------------------------------------------------


def golden_field(z, field):
    if field in FRAME_FIELDS:
        return z[field]
    rows, out, i = z[f"{field}__rows"], [], 0
    for n in z[f"{field}__lens"]:
        out.append(rows[i : i + n])
        i += n
    return out


class TrialCountMismatchError(AssertionError):
    """Span lists that agree entry by entry but differ in length, the extra entries all empty."""


def assert_same(got, want, field):
    if field in FRAME_FIELDS:
        assert got.shape == want.shape, (
            f"{field}: {got.size} frames, MATLAB {want.size}"
        )
        bad = np.flatnonzero(got != want)
        assert bad.size == 0, (
            f"{field}: {bad.size} frames differ, first at frame {bad[0] + 1}: "
            f"{got[bad[0]]} vs MATLAB {want[bad[0]]}"
        )
        return
    bad = [
        i
        for i, (g, w) in enumerate(zip(got, want, strict=False))
        if g.shape != w.shape or np.any(g != w)
    ]
    assert not bad, (
        f"{field}: entries {[i + 1 for i in bad][:10]} differ, first "
        f"{got[bad[0]].tolist()} vs MATLAB {want[bad[0]].tolist()}"
    )
    if len(got) != len(want):
        longer = got if len(got) > len(want) else want
        message = f"{field}: {len(got)} entries, MATLAB {len(want)}"
        if all(x.size == 0 for x in longer[min(len(got), len(want)) :]):
            raise TrialCountMismatchError(message + "; the extra entries are empty")
        raise AssertionError(message)


# Known differences, (case, field) -> reason. Strict: each must still fail.
D8_D9 = (
    "D8: acquisition 2 opens with packet-less frames. MATLAB forward-fills block 1's last trial into them, so "
    "that trial's span covers two acquisitions and trialFullyImaged drops it. Python follows MATLAB's "
    "trialFullyImaged (D9: every frame of the span counts) but stops the fill at the acquisition boundary "
    "(owner decision 3), so the trial's span stays in acquisition 1 and the trial is kept."
)
D10 = (
    "D10: a trial with two label runs. MATLAB keeps the last run as the trial's span; Python spans first start to "
    "last end. Kept on purpose (owner decision); MATLAB gets a follow-up."
)
TRIAL_COUNT = (
    "N1, kept on purpose (owner decision): MATLAB lists max(trial label seen in the block) trial spans per block "
    "(trial = cell(max(trialIndex), 1)); Python lists every trial of the log. When imaging stops before the "
    "block ends, MATLAB's list is shorter, so the flat trial and iteration span lists differ in length."
)
SINGLE_RUN = (
    "N2, a MATLAB bug; Python kept on purpose (owner decision): every frame carries one block label (a single label run). MATLAB's wall-clock "
    "block check calls binarySearch on one run start, which returns +-Inf, so blockIndex is NaN and makeTuples "
    "skips the block: no partial-trial check, no trial spans, labels kept. Python has no such check, so it "
    "erases the partial trial and lists the block's trials."
)
LABELS = FRAME_FIELDS[2:]
SYNTHETIC_KNOWN = (
    {("restart_between_blocks", f): D8_D9 for f in LABELS + SPAN_FIELDS}
    | {("stray_packet", f): D10 for f in SPAN_FIELDS[1:]}
    | {("stop_mid_trial", f): TRIAL_COUNT for f in SPAN_FIELDS[1:]}
    | {("only_partial_trial", f): SINGLE_RUN for f in LABELS + SPAN_FIELDS[1:]}
)


def _known(table, case, field):
    reason = table.get((case, field))
    if not reason:
        return []
    # a TRIAL_COUNT xfail accepts only that difference, so it cannot hide another one
    raises = TrialCountMismatchError if reason is TRIAL_COUNT else None
    return [pytest.mark.xfail(strict=True, reason=reason, raises=raises)]


def _load(path):
    return np.load(path, allow_pickle=False)


# ---- synthetic sessions --------------------------------------------------------------------------------------


@pytest.fixture(scope="session")
def synthetic(tmp_path_factory):
    """Build every synthetic case once: name -> (TIFFs, log)."""
    root = tmp_path_factory.mktemp("sync-golden")
    return {name: cases.build(case, root / name) for name, case in cases.CASES.items()}


@pytest.fixture(scope="session")
def python_synthetic(synthetic):
    return {name: python_sync(*inputs) for name, inputs in synthetic.items()}


def test_every_case_has_a_golden():
    assert sorted(
        p.stem for p in DATA.glob("*.npz") if p.stem != "trial_fully_imaged"
    ) == sorted(cases.CASES)


@pytest.mark.parametrize("case", sorted(cases.CASES))
def test_headers_match_get_sync_info(synthetic, case):
    """The TIFFs the generator writes now are the ones MATLAB read, and the Python header parser reads them as
    getSyncInfo did (epoch to the microsecond, the rest exactly)."""
    tiffs, _ = synthetic[case]
    with _load(DATA / f"{case}.npz") as z:
        assert [t.name for t in tiffs] == z["tiffs"].tolist()
        parsed = [python_header(t) for t in tiffs]
        assert [p[0] for p in parsed] == z["gsi_acquisition"].tolist()
        np.testing.assert_allclose(
            np.array([p[1] for p in parsed]), z["gsi_epoch"], rtol=0, atol=1e-6
        )
        assert [p[2].size for p in parsed] == z["gsi_nframes"].tolist()
        np.testing.assert_array_equal(
            np.concatenate([p[2] for p in parsed]), z["gsi_frame_time"]
        )
        np.testing.assert_array_equal(
            np.concatenate([p[3] for p in parsed]), z["gsi_sync_time"]
        )
        np.testing.assert_array_equal(np.hstack([p[4] for p in parsed]), z["gsi_data"])


@pytest.mark.parametrize(
    ("case", "field"),
    [
        pytest.param(
            case,
            field,
            id=f"{case}-{field}",
            marks=_known(SYNTHETIC_KNOWN, case, field),
        )
        for case in sorted(cases.CASES)
        for field in FIELDS
    ],
)
def test_sync_matches_matlab(python_synthetic, case, field):
    with _load(DATA / f"{case}.npz") as z:
        assert not str(z["error_message"]), f"MATLAB failed: {z['error_message']}"
        assert_same(python_synthetic[case][field], golden_field(z, field), field)


# D9 (packetless_frames_of_next_acquisition) follows MATLAB since the unified alignment, so it has no xfail.
FUNCTION_KNOWN = {}


def _function_cases():
    with _load(DATA / "trial_fully_imaged.npz") as z:
        names = z["names"]
    return [
        pytest.param(
            str(n),
            id=str(n),
            marks=[pytest.mark.xfail(strict=True, reason=FUNCTION_KNOWN[n])]
            if n in FUNCTION_KNOWN
            else [],
        )
        for n in names
    ]


@pytest.mark.parametrize("name", _function_cases())
def test_trial_fully_imaged_matches_matlab(name):
    with _load(DATA / "trial_fully_imaged.npz") as z:
        args = [
            z[f"{name}__{f}"]
            for f in (
                "iterTime",
                "frames",
                "frameTime",
                "syncTime",
                "syncIter",
                "frameAcq",
            )
        ]
        got = python_trial_fully_imaged(*args, z[f"{name}__framePeriod"])
        assert got == bool(z[f"{name}__imaged"])


# ---- real sessions (env-gated) -------------------------------------------------------------------------------

REAL_DIR = os.environ.get("U19_SYNC_GOLDEN_DIR")
# ef932 cut to 1 and 20 TIFFs stops in trial 3 and 97 of 179; the whole session and ef505 end in an aborted
# trial, so MATLAB lists every trial.
REAL_KNOWN = {
    (f"ef932_20260807_{n}tif", f): TRIAL_COUNT for n in (1, 20) for f in SPAN_FIELDS[1:]
}


def _real_sessions():
    if not REAL_DIR:
        return [
            pytest.param(
                None,
                None,
                marks=pytest.mark.skip(reason="U19_SYNC_GOLDEN_DIR is not set"),
            )
        ]
    names = sorted(p.stem for p in Path(REAL_DIR).glob("*.npz"))
    if not names:
        return [
            pytest.param(
                None, None, marks=pytest.mark.skip(reason=f"no goldens in {REAL_DIR}")
            )
        ]
    return [
        pytest.param(
            name, field, id=f"{name}-{field}", marks=_known(REAL_KNOWN, name, field)
        )
        for name in names
        for field in FIELDS
    ]


_real_cache = {}


def _real_python(root: Path, name, z):
    if name not in _real_cache:
        folder = root / "inputs" / name
        _real_cache[name] = python_sync(
            [folder / t for t in z["tiffs"]], folder / "log.mat"
        )
    return _real_cache[name]


@pytest.mark.parametrize(("session", "field"), _real_sessions())
def test_real_session_matches_matlab(session, field):
    assert REAL_DIR is not None  # Parametrization skips this test without it.
    root = Path(REAL_DIR)
    with _load(root / f"{session}.npz") as z:
        assert not str(z["error_message"]), f"MATLAB failed: {z['error_message']}"
        assert_same(
            _real_python(root, session, z)[field], golden_field(z, field), field
        )

"""The log is compared with the recording and the registered subject."""

from datetime import date

import pytest

from u19_pipeline.nwb_export.source_checks import (
    recording_date,
    same_animal,
    source_notes,
)

pytestmark = pytest.mark.no_db

SUBJECT = {
    "subject_fullname": "alice_m1",
    "subject_nickname": "m1",
    "session_date": date(2026, 7, 15),
}


# The same cases are in tests/test_nwb_export.py of tech_calendar_streamlit.
@pytest.mark.parametrize(
    ("logged", "same"),
    [
        ("alice_m1", True),
        ("m1", True),
        ("M1", True),
        ("Alice-M1", True),
        ("mouse_1", False),
        ("alice_m12", False),
        ("1", False),
        ("", False),
    ],
)
def test_an_animal_is_known_by_its_full_name_or_nickname(logged, same):
    assert same_animal(logged, "alice_m1", "m1") is same


def _recordings(root):
    run = root / "run_g0"
    run.mkdir()
    (run / "run_g0_t0.nidq.meta").write_text("fileCreateTime=2026-07-15T09:23:50\n")
    (root / "scan_00002.tif").write_bytes(b"")
    (root / "scan_00001.tif").write_bytes(
        b"II*\0 frame\nepoch = [2026  7 15 11 59 50.000]\nx = 1"
    )
    return {
        "electrophysiology": run,
        "imaging": root,
    }


def test_the_date_of_a_recording_is_in_its_own_files(tmp_path):
    for kind, path in _recordings(tmp_path).items():
        assert recording_date({"modality": kind, "path": str(path)}) == date(
            2026, 7, 15
        )
    empty = tmp_path / "empty"
    empty.mkdir()
    for kind in ("imaging", "electrophysiology"):
        assert recording_date({"modality": kind, "path": str(empty)}) is None


@pytest.mark.parametrize("kind", ["imaging", "electrophysiology", None])
@pytest.mark.parametrize("day", ["20260715", "20260716"])
def test_other_dates_and_animals_are_noted(tmp_path, kind, day):
    """Issue #293: a log of the next day was accepted without a word."""
    h5py = pytest.importorskip("h5py")
    request = {}
    if kind:
        path = str(_recordings(tmp_path)[kind])
        request = {"recording": {"modality": kind, "path": path}}
    file = tmp_path / "1.nwb"
    with h5py.File(file, "w") as nwb:
        nwb["general/session_id"] = day
        nwb["general/subject/subject_id"] = "alice_m1"
    notes = [note["message"] for note in source_notes(file, request, None)]
    same = day == "20260715"
    expected = "The log is from 2026-07-16, but the recording is from 2026-07-15."
    assert notes == ([] if same or not kind else [expected])

    # A registered session also has a date and an animal.
    notes = source_notes(file, request, {**SUBJECT, "subject_fullname": "bob_m2"})
    assert {note["importance"] for note in notes} == {"TO_CHECK"}
    text = " ".join(note["message"] for note in notes)
    assert "animal alice_m1, but the registered subject is bob_m2" in text
    assert ("registered session is from 2026-07-15" in text) is not same

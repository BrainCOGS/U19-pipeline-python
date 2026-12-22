"""The owner sees the file's corrections and placeholders."""

import pytest

pytestmark = pytest.mark.no_db


def test_corrections_placeholders_and_notes_are_listed(tmp_path):
    h5py = pytest.importorskip("h5py")
    from u19_pipeline.nwb_export.review_notes import review_notes

    path = tmp_path / "42.nwb"
    with h5py.File(path, "w") as file:
        file["general/lab"] = "Placeholder Lab"
        file["general/session_id"] = "20260715"
        file["general/experimenter"] = ["Placeholder, Experimenter"]
        file["general/notes"] = "Stopped early."
        table = file.create_group("scratch/provisional_corrections")
        for name, values in {
            "what": ["slots left out", "pulses left out"],
            "count": ["2 slots", "5 pulses"],
            "why": ["never ran", "log ended"],
            "status": ["provisional", "accepted: after the end of behavior"],
        }.items():
            table[name] = values
    found = [(note["importance"], note["message"]) for note in review_notes(path)]
    assert found == [
        ("TO_BE_CONFIRMED", "slots left out (2 slots). Why: never ran"),
        ("CORRECTION", "pulses left out (5 pulses). Why: log ended"),
        ("PLACEHOLDER", "experimenter: Placeholder, Experimenter"),
        ("PLACEHOLDER", "lab: Placeholder Lab"),
        ("NOTE", "Stopped early."),
    ]

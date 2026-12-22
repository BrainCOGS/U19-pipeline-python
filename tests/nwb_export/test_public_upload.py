"""The public archive only gets files whose values are settled."""

import pytest

from u19_pipeline.nwb_export.review_notes import check_settled, unsettled_values

pytestmark = pytest.mark.no_db


def _file(path, *, lab="J. Doe lab", status="accepted: known"):
    h5py = pytest.importorskip("h5py")
    with h5py.File(path, "w") as file:
        file["general/lab"] = lab
        # What a ViRMEn log says is data, whatever its text.
        file["general/LabMetaData/note"] = "a placeholder maze"
        for plane in range(3):
            name = f"general/optophysiology/ImagingPlane{plane}/indicator"
            if lab.startswith("Placeholder"):
                file[name] = "PLACEHOLDER: indicator not recorded here."
        table = file.create_group("scratch/provisional_corrections")
        for name, value in {
            "what": "two slots left out",
            "count": "2",
            "why": "never ran",
            "status": status,
        }.items():
            table[name] = [value]
    return path


def test_a_settled_file_can_go_public(tmp_path):
    path = _file(tmp_path / "1.nwb")
    assert unsettled_values(path) == []
    check_settled(path)


def test_the_refusal_names_each_value(tmp_path):
    path = _file(tmp_path / "1.nwb", lab="Placeholder Lab", status="provisional")
    with pytest.raises(ValueError, match="public") as refused:
        check_settled(path)
    text = str(refused.value)
    assert "lab" in text
    assert "optophysiology/ImagingPlane*/indicator" in text
    assert "two slots left out" in text
    assert len(text) <= 512

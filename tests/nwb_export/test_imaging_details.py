"""The indicator, area and wavelengths that a person gives for an imaging export."""

import math

import pytest

from u19_pipeline.nwb_export import details
from u19_pipeline.nwb_export.review_notes import check_settled, unsettled_values

pytestmark = pytest.mark.no_db

GIVEN = {
    "indicator": "GCaMP6f",
    "location": "VISp",
    "excitation_lambda": 920,
    "emission_lambda": 525.5,
}
# The two texts of the converter, for raw imaging and for Suite2p results.
RAW_TEXT = (
    "Plane 0 of 2, at ScanImage z = 10 um. PLACEHOLDER: the location says only that "
    "this is in the brain, and the wavelengths aren't recorded here."
)
SUITE2P_TEXT = (
    "ROI 2 (b) on plane 0, ScanImage z=10 um. PLACEHOLDER: indicator, location and "
    "wavelengths await metadata."
)


@pytest.fixture(params=[RAW_TEXT, SUITE2P_TEXT])
def file(request, tmp_path):
    """Two planes that share one optical channel, as the converter writes raw imaging."""
    h5py = pytest.importorskip("h5py")
    path = tmp_path / "1.nwb"
    with h5py.File(path, "w") as out:
        for number in range(2):
            plane = out.create_group(f"general/optophysiology/ImagingPlane{number}")
            plane.attrs["neurodata_type"] = "ImagingPlane"
            plane["description"] = request.param
            plane["indicator"] = "PLACEHOLDER: indicator not recorded here."
            plane["location"] = "root"
            plane["excitation_lambda"] = math.nan
            if number:
                link = "/general/optophysiology/ImagingPlane0/OpticalChannel"
                plane["OpticalChannel"] = h5py.SoftLink(link)
            else:
                channel = plane.create_group("OpticalChannel")
                channel.attrs["neurodata_type"] = "OpticalChannel"
                channel["emission_lambda"] = math.nan
    return path


def _planes(path):
    import h5py

    with h5py.File(path) as file:
        return [
            {
                "indicator": plane["indicator"].asstr()[()],
                "location": plane["location"].asstr()[()],
                "description": plane["description"].asstr()[()],
                "excitation_lambda": float(plane["excitation_lambda"][()]),
                "emission_lambda": float(plane["OpticalChannel/emission_lambda"][()]),
            }
            for plane in file["general/optophysiology"].values()
        ]


def _request(source="registered_session", modality="imaging", **imaging):
    return {
        "source": source,
        "recording": {"modality": modality},
        "details": {"imaging": imaging or GIVEN},
    }


def test_full_details_settle_every_plane(file):
    with pytest.raises(ValueError, match="public"):
        check_settled(file)
    details.set_imaging_details(file, GIVEN)
    check_settled(file)
    planes = _planes(file)
    assert len(planes) == 2
    for plane in planes:
        text = plane.pop("description")
        assert plane == GIVEN
        assert "ScanImage z" in text  # what the converter knew stays
        assert "the person who requested this export" in text


@pytest.mark.parametrize(
    ("missing", "named"),
    [
        ("indicator", "indicator"),
        ("location", "imaged area"),
        ("excitation_lambda", "excitation wavelength"),
        ("emission_lambda", "emission wavelength"),
    ],
)
def test_one_missing_detail_keeps_the_block_and_is_named(file, missing, named):
    details.set_imaging_details(
        file, {name: value for name, value in GIVEN.items() if name != missing}
    )
    found = unsettled_values(file)
    assert found
    assert all(named in value for value in found)
    others = {"imaged area", "excitation", "emission", "indicator"} - set(named.split())
    assert not any(other in value for value in found for other in others - {named})
    with pytest.raises(ValueError, match=named):
        check_settled(file)


def test_no_details_leave_the_file_as_the_converter_wrote_it(file):
    before = file.read_bytes()
    details.set_imaging_details(file, {})
    assert file.read_bytes() == before


@pytest.mark.parametrize("source", ["registered_session", "manual_paths"])
def test_both_sources_can_have_imaging_details(source):
    request = _request(source)
    assert details.read_details(request) == {"imaging": GIVEN}


@pytest.mark.parametrize(
    "bad",
    [
        {"indicator": ""},
        {"location": 3},
        {"excitation_lambda": "920"},
        {"excitation_lambda": True},
        {"emission_lambda": 0.525},
        {"emission_lambda": math.nan},
        {"power": 3},
    ],
)
def test_malformed_imaging_details_are_refused(bad):
    with pytest.raises(ValueError, match="details"):
        details.read_details(_request(**bad))


def test_only_imaging_exports_have_imaging_details():
    with pytest.raises(ValueError, match="imaging"):
        details.read_details(_request(modality="electrophysiology"))
    behavior = {"source": "manual_paths", "details": {"imaging": GIVEN}}
    with pytest.raises(ValueError, match="imaging"):
        details.read_details(behavior)


def test_a_registered_session_still_takes_the_rest_from_the_database():
    request = _request()
    request["details"]["lab"] = "Example Lab"
    with pytest.raises(ValueError, match="database"):
        details.read_details(request)

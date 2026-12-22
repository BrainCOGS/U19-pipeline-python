"""Who and what a file is about: from the lab's tables, or from the person exporting."""

from datetime import date
from types import SimpleNamespace

import pytest

from u19_pipeline.nwb_export import conversion, details

pytestmark = pytest.mark.no_db

GIVEN = {
    "experimenter": ["Doe, Jane"],
    "lab": "Example Lab",
    "subject": {
        "subject_id": "m1",
        "sex": "F",
        "date_of_birth": "2026-03-01",
        "genotype": "wt/wt",
        "strain": "C57BL6/J",
    },
}


class Table:
    """A table whose restriction and fetch only know plain rows."""

    def __init__(self, *rows):
        self.rows = rows

    def __call__(self):
        return self

    def __and__(self, key):
        return Table(
            *(r for r in self.rows if all(r.get(k) == v for k, v in key.items()))
        )

    def fetch(self, as_dict):
        assert as_dict
        return list(self.rows)


@pytest.fixture
def tables(monkeypatch):
    """The subject and lab tables, for one mouse."""
    subject = {
        "subject_fullname": "jdoe_m1",
        "user_id": "jdoe",
        "sex": "Female",
        "dob": date(2026, 3, 1),
        "line": "Thy1-GP5.3",
    }
    user = {"user_id": "jdoe", "full_name": "Jane Doe"}
    line = {
        "line": "Thy1-GP5.3",
        "binomial": "Mus musculus",
        "strain_name": "C57BL6/J",
    }
    rows = {"subject": subject, "user": user, "line": line}
    modules = {
        "subject": SimpleNamespace(Subject=Table(subject), Line=Table(line)),
        "lab": SimpleNamespace(
            User=Table(user),
            UserLab=Table({"user_id": "jdoe", "lab": "doelab"}),
            Lab=Table({"lab": "doelab", "pi_name": "J. Doe"}),
        ),
        "nwb_production": SimpleNamespace(),
    }
    import datajoint as dj

    monkeypatch.setitem(dj.config, "custom", {"database.prefix": "u19_test_"})
    monkeypatch.setattr(
        dj,
        "create_virtual_module",
        lambda name, _schema: modules[name],
    )
    return rows


def _metadata(description="ViRMEn behavior session."):
    found = conversion.query_metadata({"subject_fullname": "jdoe_m1"})
    return conversion.converter_metadata(found, description)


def test_a_registered_session_uses_the_labs_tables(tables):
    """Issue #293: the file said "Placeholder Lab" and "Placeholder Institution"."""
    out = _metadata()
    assert out["institution"] == "Princeton University"
    assert out["lab"] == "J. Doe lab"
    assert out["experimenter"] == ["Doe, Jane"]
    subject = out["subject"]
    assert (subject["sex"], subject["species"]) == ("F", "Mus musculus")
    assert (subject["strain"], subject["genotype"]) == ("C57BL6/J", "Thy1-GP5.3")
    assert subject["date_of_birth"].date() == date(2026, 3, 1)
    assert "placeholder" not in str(out).lower()


@pytest.mark.parametrize("name", [None, "Jane", ""])
def test_a_missing_name_is_not_replaced_by_a_user_id(tables, name):
    tables["user"]["full_name"] = name
    out = _metadata()
    assert "experimenter" not in out  # the converter's placeholder stays
    assert out["lab"] == "J. Doe lab"


def test_a_missing_line_and_birth_date_are_not_invented(tables):
    tables["subject"].update(line=None, dob=None)
    subject = _metadata()["subject"]
    assert not {"strain", "genotype", "date_of_birth"} & set(subject)
    assert "PLACEHOLDER: age" in subject["description"]
    tables["subject"]["line"] = "Unknown"  # a row of the Line table
    tables["line"]["line"] = "Unknown"
    assert "genotype" not in _metadata()["subject"]


def test_a_name_that_starts_with_the_last_name_is_kept(tables):
    tables["user"]["full_name"] = "Doe, Jane"
    assert _metadata()["experimenter"] == ["Doe, Jane"]


def test_the_institution_can_be_set(monkeypatch):
    monkeypatch.setenv("NWB_INSTITUTION", "Another University")
    assert conversion.converter_metadata({})["institution"] == "Another University"


def test_a_hand_picked_export_uses_the_given_details():
    out = details.details_metadata(GIVEN, "ViRMEn behavior session.")
    assert out["institution"] == "Princeton University"
    assert (out["experimenter"], out["lab"]) == (["Doe, Jane"], "Example Lab")
    subject = out["subject"]
    assert "subject_id" not in subject  # the converter takes it from the log
    assert (subject["sex"], subject["genotype"]) == ("F", "wt/wt")
    assert subject["date_of_birth"].date() == date(2026, 3, 1)
    assert "placeholder" not in str(out).lower()


def test_missing_details_keep_their_placeholders():
    out = details.details_metadata({}, "ViRMEn behavior session.")
    assert not {"experimenter", "lab"} & set(out)
    assert out["subject"]["sex"] == "U"
    text = out["subject"]["description"]
    assert "PLACEHOLDER: sex and age" in text
    aged = details.details_metadata({"subject": {"age": "P120D"}}, "x")["subject"]
    assert aged["age"] == "P120D"
    assert "PLACEHOLDER: sex is" in aged["description"]


@pytest.mark.parametrize(
    "bad",
    [
        {"experimenter": ["Jane Doe"]},
        {"experimenter": "Doe, Jane"},
        {"lab": ""},
        {"unknown": 1},
        {"subject": {"sex": "girl"}},
        {"subject": {"age": "90 days"}},
        {"subject": {"date_of_birth": "March"}},
        {"subject": {"age": "P9D", "date_of_birth": "2026-03-01"}},
        {"subject": {"subject_id": "a/b"}},
    ],
)
def test_malformed_details_are_refused(bad):
    with pytest.raises(ValueError, match="details"):
        details.read_details({"source": "manual_paths", "details": bad})


def test_details_are_only_for_hand_picked_exports():
    request = {"source": "registered_session", "details": GIVEN}
    with pytest.raises(ValueError, match="hand-picked"):
        details.read_details(request)
    assert details.read_details({"source": "registered_session"}) == {}
    assert details.read_details({"source": "manual_paths", "details": GIVEN}) == GIVEN


def test_the_given_subject_id_replaces_the_one_of_the_log(tmp_path):
    h5py = pytest.importorskip("h5py")
    path = tmp_path / "1.nwb"
    with h5py.File(path, "w") as file:
        file["general/subject/subject_id"] = "mouse_1"
    details.set_subject_id(path, "m1")
    with h5py.File(path) as file:
        assert file["general/subject/subject_id"].asstr()[()] == "m1"

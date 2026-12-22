"""What the person who hand-picks sources says about the file: who, where and which animal.

A registered session gets this from the database (``conversion.query_metadata``), except
the imaging details, which no table holds completely. Nothing here is required. What is missing keeps the converter's placeholder, which only stops an
upload to the public archive.
"""

import math
import re
from datetime import date, datetime
from pathlib import Path

from u19_pipeline.nwb_export.conversion import LAB_TIME_ZONE, export_metadata

SEXES = {"M", "F", "O", "U"}
SUBJECT_TEXT = ("subject_id", "genotype", "strain")
# NWB's names of the imaging details, and what the website calls them.
IMAGING_TEXT = {"indicator": "indicator", "location": "imaged area"}
WAVELENGTHS = {
    "excitation_lambda": "excitation wavelength",
    "emission_lambda": "emission wavelength",
}


def _is_text(value: object) -> bool:
    return isinstance(value, str) and 0 < len(value.strip()) <= 255


def _is_date(value: object) -> bool:
    try:
        date.fromisoformat(value)  # type: ignore[ty:invalid-argument-type]
    except (TypeError, ValueError):
        return False
    return True


def _is_wavelength(value: object) -> bool:
    """A number of nanometers."""
    return (
        isinstance(value, int | float)
        and not isinstance(value, bool)
        and math.isfinite(value)
        and 300 <= value <= 2000
    )


def _imaging_problem(imaging: object) -> str | None:
    if not isinstance(imaging, dict) or set(imaging) - {*IMAGING_TEXT, *WAVELENGTHS}:
        return "the imaging details have unknown fields"
    for name, label in IMAGING_TEXT.items():
        if name in imaging and not _is_text(imaging[name]):
            return f"the {label} is empty or too long"
    for name, label in WAVELENGTHS.items():
        if name in imaging and not _is_wavelength(imaging[name]):
            return f"the {label} is a number of nanometers, from 300 to 2000"
    return None


def _problem(details: object) -> str | None:
    if not isinstance(details, dict) or set(details) - {
        "experimenter",
        "lab",
        "subject",
        "imaging",
    }:
        return "name the experimenter, the lab, the subject and the imaging only"
    if problem := _imaging_problem(details.get("imaging", {})):
        return problem
    names = details.get("experimenter", ["Last, First"])
    if (
        not isinstance(names, list)
        or not names
        or not all(
            _is_text(name) and re.fullmatch(r"[^,]+, [^,]+", name) for name in names
        )
    ):
        return 'write each experimenter as "Last, First"'
    if "lab" in details and not _is_text(details["lab"]):
        return "the lab is empty or too long"
    subject = details.get("subject", {})
    known = {*SUBJECT_TEXT, "sex", "date_of_birth", "age"}
    if not isinstance(subject, dict) or set(subject) - known:
        return "the subject has unknown fields"
    if not all(_is_text(subject[name]) for name in SUBJECT_TEXT if name in subject):
        return "a subject field is empty or too long"
    if "/" in subject.get("subject_id", ""):
        return "the subject ID cannot have a slash"
    if subject.get("sex", "U") not in SEXES:
        return f"the sex is one of {', '.join(sorted(SEXES))}"
    if "date_of_birth" in subject and not _is_date(subject["date_of_birth"]):
        return "the date of birth is not a date"
    if "age" in subject and not re.fullmatch(r"P\d{1,4}D", str(subject["age"])):
        return 'the age is a number of days, such as "P90D"'
    if "age" in subject and "date_of_birth" in subject:
        return "give the date of birth or the age, not both"
    return None


def read_details(request: dict) -> dict:
    """The checked details of a request; empty when it has none."""
    details = request.get("details")
    if details is None:
        return {}
    if problem := _problem(details):
        raise ValueError(f"The details of this export are not valid: {problem}.")
    if request.get("source") != "manual_paths" and set(details) - {"imaging"}:
        raise ValueError(
            "Only hand-picked exports have these details; registered sessions use the "
            "database."
        )
    modality = (request.get("recording") or {}).get("modality")
    if "imaging" in details and modality != "imaging":
        raise ValueError("Only imaging exports have imaging details.")
    return details


def details_metadata(details: dict, description: str) -> dict:
    """The details in the form the converter takes, without the subject ID."""
    out = export_metadata(description)
    out.update(
        {name: details[name] for name in ("experimenter", "lab") if name in details}
    )
    given = details.get("subject", {})
    subject = {"species": "Mus musculus", "sex": given.get("sex", "U")}
    subject.update(
        {name: given[name] for name in ("genotype", "strain") if name in given}
    )
    missing = [] if "sex" in given else ["sex"]
    if "date_of_birth" in given:
        born = datetime.fromisoformat(given["date_of_birth"])
        subject["date_of_birth"] = born.replace(tzinfo=LAB_TIME_ZONE)
    else:
        subject["age"] = given.get("age", "P90D")
        missing += [] if "age" in given else ["age"]
    text = ["Details from the person who requested this export."] if given else []
    if missing:
        verb = "are not real values" if len(missing) > 1 else "is not a real value"
        text.append(f"PLACEHOLDER: {' and '.join(missing)} {verb}.")
    out["subject"] = {**subject, "description": " ".join(text)}
    return out


def set_subject_id(path: Path, subject_id: str) -> None:
    """Replace the animal's name of the ViRMEn log, which the converter wrote."""
    import h5py

    with h5py.File(path, "a") as file:
        file["general/subject/subject_id"][()] = subject_id


def _listed(names: list[str]) -> str:
    return " and ".join(filter(None, [", ".join(names[:-1]), names[-1]]))


def set_imaging_details(path: Path, imaging: dict) -> None:
    """Put the given indicator, area and wavelengths in every imaging plane.

    The converter only writes placeholders for them. Each plane's description says who
    gave the values, and names those that are still missing.
    """
    if not imaging:
        return
    import h5py

    labels = {**IMAGING_TEXT, **WAVELENGTHS}
    given = _listed([label for name, label in labels.items() if name in imaging])
    # A missing indicator keeps the placeholder in its own field.
    missing = [
        label
        for name, label in labels.items()
        if name not in imaging and name != "indicator"
    ]
    note = f"From the person who requested this export: {given}."
    if missing:
        note += f" PLACEHOLDER: no value for the {_listed(missing)}."
    with h5py.File(path, "a") as file:
        for plane in file["general/optophysiology"].values():
            if plane.attrs.get("neurodata_type") != "ImagingPlane":
                continue
            known = plane["description"].asstr()[()].partition(" PLACEHOLDER: ")[0]
            plane["description"][()] = f"{known} {note}"
            for name in ("indicator", "location", "excitation_lambda"):
                if name in imaging:
                    plane[name][()] = imaging[name]
            for channel in plane.values():
                kind = channel.attrs.get("neurodata_type")
                if kind == "OpticalChannel" and "emission_lambda" in imaging:
                    channel["emission_lambda"][()] = imaging["emission_lambda"]

"""What the person who hand-picks sources says about the file: who, where and which animal.

A registered session gets this from the database (``conversion.query_metadata``). Nothing
here is required. What is missing keeps the converter's placeholder, which only stops an
upload to the public archive.
"""

import re
from datetime import date, datetime
from pathlib import Path

from u19_pipeline.nwb_export.conversion import LAB_TIME_ZONE, export_metadata

SEXES = {"M", "F", "O", "U"}
SUBJECT_TEXT = ("subject_id", "genotype", "strain")


def _is_text(value: object) -> bool:
    return isinstance(value, str) and 0 < len(value.strip()) <= 255


def _is_date(value: object) -> bool:
    try:
        date.fromisoformat(value)  # type: ignore[ty:invalid-argument-type]
    except (TypeError, ValueError):
        return False
    return True


def _problem(details: object) -> str | None:
    if not isinstance(details, dict) or set(details) - {
        "experimenter",
        "lab",
        "subject",
    }:
        return "name the experimenter, the lab and the subject only"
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
    if request.get("source") != "manual_paths":
        raise ValueError(
            "Only hand-picked exports have details; registered sessions use the "
            "database."
        )
    if problem := _problem(details):
        raise ValueError(f"The details of this export are not valid: {problem}.")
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

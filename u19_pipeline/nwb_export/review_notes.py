"""What the owner of an export must know about its file before uploading it.

The converter writes corrections, notes and placeholder values into the NWB file. The
website shows the validation report, not the file, so they go into that report.
"""

import re
from pathlib import Path

CORRECTIONS = "scratch/provisional_corrections"
# The NWB Export Jobs page warns about these two before an upload.
TO_CONFIRM = "TO_BE_CONFIRMED"
PLACEHOLDER = "PLACEHOLDER"


def _corrections(file) -> list[tuple[str, str]]:
    if CORRECTIONS not in file:
        return []
    table = file[CORRECTIONS]
    columns = [table[name].asstr()[()] for name in ("what", "count", "why", "status")]
    return [
        (
            TO_CONFIRM if status == "provisional" else "CORRECTION",
            f"{what} ({count}). Why: {why}",
        )
        for what, count, why, status in zip(*columns, strict=True)
    ]


def _placeholders(file) -> list[tuple[str, str]]:
    import h5py

    found = []

    def visit(name, item):
        if not isinstance(item, h5py.Dataset) or item.size != 1:
            return
        if h5py.check_string_dtype(item.dtype) is None:
            return
        value = item.asstr()[()]
        text = value if isinstance(value, str) else str(value.ravel()[0])
        if "placeholder" in text.lower():
            found.append((PLACEHOLDER, f"{name}: {text}"))

    if "general" in file:
        for name, group in file["general"].items():
            # ViRMEn's own settings are data, whatever they say.
            if name != "LabMetaData":
                visit(name, group)
                if isinstance(group, h5py.Group):
                    group.visititems(
                        lambda path, item, at=name: visit(f"{at}/{path}", item)
                    )
    return found


def _short_name(message: str) -> str:
    """The field of a placeholder; for a description, also what it says is missing."""
    name, _, text = message.partition(": ")
    missing = text.partition("PLACEHOLDER: ")[2].rstrip(".")
    if name.endswith("/description") and missing:
        return f"{name} ({missing})"
    return name


def unsettled_values(path: Path) -> list[str]:
    """What has to be real or confirmed before the file is public, by short names."""
    import h5py

    with h5py.File(path) as file:
        corrections = [
            f"to be confirmed: {message}"
            for importance, message in _corrections(file)
            if importance == TO_CONFIRM
        ]
        names = [_short_name(message) for _, message in _placeholders(file)]
    # One name for all imaging planes.
    names = [
        re.sub(r"(ImagingPlane|OpticalChannel)[^/]*", r"\1*", name) for name in names
    ]
    return [*dict.fromkeys(names), *corrections]


def check_settled(path: Path) -> None:
    """Refuse a file for the public archive while it has unsettled values."""
    if found := unsettled_values(path):
        text = "; ".join(found)
        text = text if len(text) <= 330 else f"{text[:327]}..."
        raise ValueError(
            "This file cannot go to the public DANDI archive yet. It has placeholder "
            f"values or corrections to be confirmed: {text}. The sandbox still takes it."
        )


def review_notes(path: Path) -> list[dict[str, str]]:
    """The file's corrections, placeholders and notes, as validation report messages."""
    import h5py

    with h5py.File(path) as file:
        found = _corrections(file) + _placeholders(file)
        if "general/notes" in file:
            found.append(("NOTE", file["general/notes"].asstr()[()]))
    return [
        {"importance": importance, "message": message, "check": "Converter"}
        for importance, message in found
    ]

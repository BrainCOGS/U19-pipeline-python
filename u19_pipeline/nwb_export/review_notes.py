"""What the owner of an export must know about its file before uploading it.

The converter writes corrections, notes and placeholder values into the NWB file. The
website shows the validation report, not the file, so they go into that report.
"""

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
        file["general"].visititems(visit)
    return found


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

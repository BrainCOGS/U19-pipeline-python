"""Compare the ViRMEn log of a file with its recording and its registered session.

The pulses or packets have to match for a conversion to succeed, so a difference here is
for the owner to look at, not a reason to refuse. The website compares the same things
before a job is queued (``nwb_sources.py``).
"""

import re
from datetime import date, datetime
from itertools import islice
from pathlib import Path

TO_CHECK = "TO_CHECK"
# The first frame's header follows ScanImage's settings, a few hundred kB.
TIFF_HEADER_BYTES = 2_000_000


def _fold(name: object) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name or "").lower())


def same_animal(logged: str, fullname: str, nickname: str) -> bool:
    """Whether a log's animal is the subject: ViRMEn has either name of it."""
    names = {_fold(fullname), _fold(nickname), _fold(fullname.rpartition("_")[2])}
    return bool(_fold(logged)) and _fold(logged) in names


def read_meta(folder: Path) -> tuple[str, dict[str, str]]:
    """The kind ("nidq", "obx" or "ap") and settings of a SpikeGLX run's sync file.

    A run without a sync file gives its first AP file, for the date; ("", {}) without any.
    """
    for kind in ("nidq", "obx", "ap"):
        found = sorted(folder.glob(f"*.{kind}.meta"))
        if kind == "ap":
            found = found or sorted(folder.glob(f"*_imec*/*.{kind}.meta"))
        if found:
            lines = found[0].read_text(errors="replace").splitlines()
            return kind, dict(line.split("=", 1) for line in lines if "=" in line)
    return "", {}


def _first_tiff(path: Path) -> Path | None:
    if path.is_file():
        return path
    original = path / "originalStacks"
    folder = original if original.is_dir() else path
    found = (
        item for item in folder.iterdir() if item.suffix.lower() in {".tif", ".tiff"}
    )
    return min(found, default=None)


def recording_date(recording: dict) -> date | None:
    """The day a recording started, from its own files; None if they don't say."""
    path = Path(recording["path"])
    try:
        if recording["modality"] == "electrophysiology":
            created = read_meta(path)[1].get("fileCreateTime", "")
            return datetime.fromisoformat(created).date()
        tiff = _first_tiff(path)
        if tiff is None:
            return None
        with tiff.open("rb") as file:
            header = file.read(TIFF_HEADER_BYTES)
        epoch = re.search(rb"epoch = \[([^\]]*)\]", header)
        numbers = re.findall(rb"\d+", epoch[1]) if epoch else []
        return date(*map(int, islice(numbers, 3)))
    except (OSError, TypeError, ValueError):
        return None


def source_notes(path: Path, request: dict, session: dict | None) -> list[dict]:
    """Report messages for a log of another day or animal.

    *session* is the registered session with ``subject_fullname``, ``subject_nickname``
    and ``session_date``. The converter's session ID is the log's date, and its subject
    ID the log's animal.
    """
    import h5py

    with h5py.File(path) as file:
        day = (
            file["general/session_id"].asstr()[()]
            if "general/session_id" in file
            else ""
        )
        subject = "general/subject/subject_id"
        animal = file[subject].asstr()[()] if subject in file else ""
    logged = date.fromisoformat(day) if re.fullmatch(r"\d{8}", day) else None
    dates = []
    if recording := request.get("recording"):
        dates.append(("recording", recording_date(recording)))
    if session:
        dates.append(("registered session", session["session_date"]))
    found = [
        f"The log is from {logged}, but the {what} is from {other}."
        for what, other in dates
        if logged and other and logged != other
    ]
    if session and animal:
        fullname, nickname = session["subject_fullname"], session["subject_nickname"]
        if not same_animal(animal, fullname, nickname):
            found.append(
                f"The log is of animal {animal}, but the registered subject is {fullname}."
            )
    return [
        {"importance": TO_CHECK, "message": message, "check": "Sources"}
        for message in found
    ]

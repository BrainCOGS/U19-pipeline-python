"""Source requests for session-based jobs queued by the first NWB job page.

That page stored a session, the ``recording_process`` jobs the user picked and an
output path, but no input paths. The worker turns such a job into a source request,
so it takes the same checked conversion as new jobs and then waits for review.
"""

import re
from pathlib import Path
from typing import Any

from u19_pipeline.nwb_export.source_request import DATA_ROOT

MODALITIES = {"ephys": "electrophysiology", "imaging": "imaging"}
# Jobs that name their inputs keep the conversion of scripts/run_nwb_export.py.
EXPLICIT_INPUTS = {
    "virmen_file",
    "kilosort_dir",
    "tiff_paths",
    "suite2p_dirs",
    "recording_ids",
    "paramset_idx",
}
RESUBMIT = "Queue it again on the NWB Export page"


# The names the shared lab folder has on the lab's computers.
LAB_ALIASES = (
    "/braininit",
    "braininit",
    "/mnt/braininit",
    "/Volumes/braininit",
    "//cup.pni.princeton.edu/braininit",
    "Z:",
)


def lab_path(value: str, base: Path | None = None, *, root: Path = DATA_ROOT) -> Path:
    """A path stored in the database, on this host.

    The website reads the same paths with ``registered_path`` in ``nwb_sources.py``.
    Both have the same test cases.
    """
    path = Path(value.replace("\\", "/"))
    for alias in map(Path, LAB_ALIASES):
        if path.is_relative_to(alias):
            return root.parent / path.relative_to(alias)
    if path.parts[:1] == ("Data",):
        return root.parent / path
    if path.parts[:1] in {("Raw",), ("Processed",)}:
        return root / path
    return (base or root) / path


def _is_raw(modality: dict) -> bool:
    # Text, or the DataModalityTypeEnum numbers of raw ephys and imaging.
    return str(modality.get("modality_type")) in {"raw", "2", "4"}


def _choose_results(
    name: str, modality: dict, params: dict, recordings: set, processing: list[dict]
) -> list[dict]:
    """The pipeline jobs the user picked, one for each probe or field."""
    selected = {int(job_id) for job_id in params.get(f"selected_{name}_jobs") or []}
    numbers = modality.get("numbers") or []
    rows = [
        row
        for row in processing
        if row["recording_id"] in recordings
        and row["recording_process_post_path"]
        and (
            row["job_id"] in selected
            if selected
            else not numbers or row["fragment_number"] in numbers
        )
    ]
    if not rows or selected - {row["job_id"] for row in rows}:
        raise ValueError(
            f"The processed {name} results of this old job are no longer registered. {RESUBMIT}."
        )
    by_fragment: dict = {}
    for row in sorted(rows, key=lambda row: row["job_id"]):
        found = re.findall(r"imec\d+", row["recording_process_post_path"])
        unit = found[-1] if found and name == "ephys" else row["fragment_number"]
        by_fragment.setdefault(unit, []).append(row)
    for unit, choices in by_fragment.items():
        if len(choices) > 1:
            jobs = ", ".join(str(row["job_id"]) for row in choices)
            raise ValueError(
                f"This old job has several results for {name} {unit} (jobs {jobs}). "
                f"{RESUBMIT} and choose one."
            )
    return [
        {
            **row,
            "unit": unit
            if name == "ephys" and isinstance(unit, str)
            else f"imec{unit}",
        }
        for unit, [row] in sorted(by_fragment.items(), key=lambda item: str(item[0]))
    ]


def build_request(
    session: dict,
    modalities: list[dict],
    params: dict,
    *,
    behavior: str,
    recordings: list[dict],
    processing: list[dict],
    root: Path = DATA_ROOT,
) -> dict[str, Any]:
    """The source request of an old job, from its rows and its session's database rows.

    ``modalities`` are NwbExportModality rows with their numbers parsed as ``numbers``.
    """
    if not behavior:
        raise ValueError("The session of this old job has no registered ViRMEn log.")
    request: dict[str, Any] = {
        "version": 3,
        "source": "registered_session",
        "session": {field: str(value) for field, value in session.items()},
        "behavior_path": str(lab_path(behavior, root=root)),
    }
    wanted = [row for row in modalities if row["modality_name"] in MODALITIES]
    if not wanted:
        return request
    if len(wanted) > 1:
        raise ValueError(
            "This old job asks for ephys and imaging in one file, which is not "
            f"supported. {RESUBMIT} as two jobs."
        )
    [modality] = wanted
    name = modality["modality_name"]
    kind = MODALITIES[name]
    linked = {
        row["recording_id"]: row["recording_directory"]
        for row in recordings
        if row["recording_modality"] == kind
    }
    raw = _is_raw(modality)
    results = (
        [] if raw else _choose_results(name, modality, params, set(linked), processing)
    )
    ids = {row["recording_id"] for row in results} or set(linked)
    if len(ids) != 1:
        problem = "several" if ids else "no"
        raise ValueError(
            f"The session of this old job has {problem} {name} recordings. {RESUBMIT}."
        )
    [recording_id] = ids
    selected: dict[str, Any] = {
        "modality": kind,
        "recording_id": int(recording_id),
        "path": str(lab_path(linked[recording_id], root / "Raw" / kind, root=root)),
    }
    folders = [
        str(
            lab_path(
                row["recording_process_post_path"], root / "Processed" / kind, root=root
            )
        )
        for row in results
    ]
    if name == "ephys":
        selected["raw"] = ["ap", "lf"] if raw else []
        if folders:
            selected["sorted"] = dict(
                zip((row["unit"] for row in results), folders, strict=True)
            )
    else:
        selected["raw"] = raw
        if folders:
            selected["suite2p"] = folders
    return {**request, "recording": selected}


def request_for_job(session: dict, modalities: list[dict], params: dict) -> dict:
    """``build_request`` with the session's rows read from the database."""
    import datajoint as dj

    from u19_pipeline import acquisition, recording

    behavior = (acquisition.SessionStarted & session).fetch(
        "new_remote_path_behavior_file"
    )
    linked = recording.Recording & (recording.Recording.BehaviorSession & session)
    recordings = linked.fetch(
        "recording_id", "recording_modality", "recording_directory", as_dict=True
    )
    processing = []
    if any(row["modality_name"] in MODALITIES for row in modalities):
        # Its module imports the element packages, which the worker does not install.
        process = dj.create_virtual_module(
            "recording_process",
            dj.config["custom"]["database.prefix"] + "recording_process",
        )
        processing = (process.Processing & linked.proj()).fetch(
            "job_id",
            "recording_id",
            "fragment_number",
            "recording_process_post_path",
            as_dict=True,
        )
    return build_request(
        session,
        modalities,
        params,
        behavior=str(behavior[0] or "") if len(behavior) else "",
        recordings=list(recordings),
        processing=list(processing),
    )

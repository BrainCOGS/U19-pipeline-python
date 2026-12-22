"""Jobs of the first NWB job page become source requests (issue #289)."""

from typing import Any

import pytest

from u19_pipeline.nwb_export.old_jobs import build_request, lab_path
from u19_pipeline.nwb_export.source_request import DATA_ROOT, resolve_sources

SESSION = {
    "subject_fullname": "alice_m1",
    "session_date": "2026-07-15",
    "session_number": 0,
}
RECORDINGS = [
    {
        "recording_id": 1,
        "recording_modality": "electrophysiology",
        "recording_directory": "alice/m1/run_g0",
    },
    {
        "recording_id": 2,
        "recording_modality": "imaging",
        "recording_directory": "/braininit/Data/Raw/imaging/alice/scan",
    },
]


def _job(job_id, recording_id, fragment, path):
    return {
        "job_id": job_id,
        "recording_id": recording_id,
        "fragment_number": fragment,
        "recording_process_post_path": path,
    }


PROCESSING = [
    _job(5, 1, 0, "alice/m1/run_g0/run_g0_imec0/job_id_5"),
    _job(6, 1, 1, "alice/m1/run_g0/run_g0_imec1/job_id_6"),
    _job(9, 1, 0, "alice/m1/run_g0/run_g0_imec0/job_id_9"),
    _job(7, 2, 0, "alice/scan/job_id_7"),
    _job(8, 2, 1, "alice/scan/job_id_8"),
]


def _build(modalities, params=None, **rows):
    found: dict[str, Any] = {
        "behavior": "/braininit/Data/Raw/behavior/alice/log.mat",
        "recordings": RECORDINGS,
        "processing": PROCESSING,
        **rows,
    }
    return build_request(SESSION, modalities, params or {}, **found)


def _modality(name, kind="processed", numbers=()):
    return {"modality_name": name, "modality_type": kind, "numbers": list(numbers)}


def test_behavior_only():
    request = _build([_modality("behavior", "towers_task")])
    assert request["behavior_path"] == str(DATA_ROOT / "Raw/behavior/alice/log.mat")
    assert request["session"] == {**SESSION, "session_number": "0"}
    assert "recording" not in request


def test_sorted_jobs_become_one_folder_per_probe():
    """The page stored pipeline job IDs in probe_numbers."""
    request = _build(
        [_modality("ephys", numbers=[5, 6])], {"selected_ephys_jobs": [5, 6]}
    )
    base = DATA_ROOT / "Processed/electrophysiology/alice/m1/run_g0"
    assert request["recording"] == {
        "modality": "electrophysiology",
        "recording_id": 1,
        "path": str(DATA_ROOT / "Raw/electrophysiology/alice/m1/run_g0"),
        "raw": [],
        "sorted": {
            "imec0": str(base / "run_g0_imec0/job_id_5"),
            "imec1": str(base / "run_g0_imec1/job_id_6"),
        },
    }


def test_every_suite2p_folder_is_kept():
    request = _build([_modality("imaging")], {"selected_imaging_jobs": [7, 8]})
    base = DATA_ROOT / "Processed/imaging/alice/scan"
    assert request["recording"]["path"] == str(DATA_ROOT / "Raw/imaging/alice/scan")
    assert request["recording"]["raw"] is False
    assert request["recording"]["suite2p"] == [
        str(base / "job_id_7"),
        str(base / "job_id_8"),
    ]


@pytest.mark.parametrize(
    ("name", "kind", "raw"),
    [("ephys", "raw", ["ap", "lf"]), ("imaging", "raw", True), ("imaging", "4", True)],
)
def test_raw_jobs_export_the_linked_recording(name, kind, raw):
    recording = _build([_modality(name, kind)])["recording"]
    assert recording["raw"] == raw
    assert not {"sorted", "suite2p"} & set(recording)


@pytest.mark.parametrize(
    ("modalities", "params", "rows", "message"),
    [
        (["behavior"], {}, {"behavior": ""}, "no registered ViRMEn log"),
        (["ephys"], {"selected_ephys_jobs": [5, 9]}, {}, r"imec0 \(jobs 5, 9\)"),
        (["ephys"], {"selected_ephys_jobs": [5, 77]}, {}, "no longer registered"),
        (
            ["imaging"],
            {"selected_imaging_jobs": [7]},
            {"processing": []},
            "no longer registered",
        ),
    ],
)
def test_ambiguous_jobs_are_refused(modalities, params, rows, message):
    """The worker never picks a result the user did not choose."""
    with pytest.raises(ValueError, match=message):
        _build([_modality(name) for name in modalities], params, **rows)


def _page(ephys=None, imaging=None, behavior=True, **changes):
    """export_parameters as the first page wrote them. A list ticks the modality."""
    return {
        "include_behavior": behavior,
        "include_ephys": ephys is not None,
        "selected_ephys_jobs": ephys or [],
        "include_imaging": imaging is not None,
        "selected_imaging_jobs": imaging or [],
        "dandiset_id": None,
        **changes,
    }


BEHAVIOR = _modality("behavior", "towers_task")


def test_a_choice_stored_only_in_the_parameters_is_kept():
    """The page wrote no modality rows at first."""
    request = _build([], _page(ephys=[5]))
    assert list(request["recording"]["sorted"]) == ["imec0"]
    request = _build([], _page(imaging=[7]))
    assert request["recording"]["suite2p"][0].endswith("job_id_7")
    assert "recording" not in _build([], _page())


def test_preselected_jobs_of_an_unticked_modality_are_ignored():
    """The page listed every job by default, also while the box was not ticked."""
    params = _page(selected_ephys_jobs=[5, 6], selected_imaging_jobs=[7])
    assert "recording" not in _build([BEHAVIOR], params)


@pytest.mark.parametrize(
    ("modalities", "params", "message"),
    [
        ([], {}, "does not say what to export"),
        ([BEHAVIOR], _page(ephys=[]), "names no processed ephys results"),
        ([_modality("imaging")], {}, "names no processed imaging results"),
        ([], _page(ephys=[5], imaging=[7]), "two jobs"),
        ([_modality("ephys", numbers=[5])], _page(), "lists ephys.*not ticked"),
        (
            [_modality("ephys", numbers=[5])],
            _page(ephys=[5, 6]),
            r"different ephys jobs \(5 and 5, 6\)",
        ),
        ([], _page(behavior=False, ephys=[5]), "without behavior"),
        ([_modality("video")], {}, "video"),
        ([_modality("ephys", numbers=[0, 1, 2])], {}, "ephys 2"),
        ([_modality("ephys", "raw", numbers=[0])], {}, "only ephys 0"),
    ],
)
def test_incomplete_or_contradictory_jobs_are_refused(modalities, params, message):
    with pytest.raises(ValueError, match=message):
        _build(modalities, params)


def test_numbers_can_name_every_probe():
    """Jobs submitted without the page name probes, not pipeline jobs."""
    processing = [job for job in PROCESSING if job["job_id"] != 9]
    request = _build([_modality("ephys", numbers=[0, 1])], processing=processing)
    assert list(request["recording"]["sorted"]) == ["imec0", "imec1"]


def test_a_raw_job_needs_one_recording():
    second = {**RECORDINGS[0], "recording_id": 3}
    with pytest.raises(ValueError, match="several ephys recordings"):
        _build([_modality("ephys", "raw")], recordings=[*RECORDINGS, second])
    with pytest.raises(ValueError, match="no ephys recordings"):
        _build([_modality("ephys", "raw")], recordings=RECORDINGS[1:])


# The same cases are in tests/test_nwb_export.py of tech_calendar_streamlit.
PATH_CASES = {
    "/braininit/Data/Raw/a.mat": "Raw/a.mat",
    "braininit/Data/Raw/a.mat": "Raw/a.mat",
    "/mnt/braininit/Data/Raw/a.mat": "Raw/a.mat",
    "/mnt/cup/braininit/Data/Raw/a.mat": "Raw/a.mat",
    "/Volumes/braininit/Data/Raw/a.mat": "Raw/a.mat",
    r"\\cup.pni.princeton.edu\braininit\Data\Raw\a.mat": "Raw/a.mat",
    r"Z:\Data\Raw\a.mat": "Raw/a.mat",
    "/jukebox/braininit/Data/Raw/a.mat": "Raw/a.mat",
    "//cup/braininit/Data/Raw/a.mat": "Raw/a.mat",
    r"\\cup\braininit\Data\Raw\a.mat": "Raw/a.mat",
    "smb://cup.pni.princeton.edu/braininit/Data/Raw/a.mat": "Raw/a.mat",
    "smb://cup/braininit/Data/Raw/a.mat": "Raw/a.mat",
    # Another file server, so it stays outside Data.
    "/mnt/bucket/braininit/Data/Raw/a.mat": "/mnt/bucket/braininit/Data/Raw/a.mat",
    "Data/Raw/a.mat": "Raw/a.mat",
    "Raw/imaging/abc": "Raw/imaging/abc",
    "Processed/imaging/abc": "Processed/imaging/abc",
    "abc/scan": "Raw/imaging/abc/scan",
}


@pytest.mark.parametrize(("stored", "expected"), PATH_CASES.items())
def test_stored_paths_match_the_website(stored, expected):
    base = DATA_ROOT / "Raw" / "imaging"
    assert lab_path(stored, base) == DATA_ROOT / expected


def test_a_request_can_hold_one_suite2p_folder_per_field(tmp_path):
    (tmp_path / "log.mat").touch()
    (tmp_path / "a.tif").touch()
    folders = [tmp_path / name for name in ("roi1", "roi2")]
    for folder in folders:
        (folder / "suite2p" / "plane0").mkdir(parents=True)
    request = {
        "version": 3,
        "source": "manual_paths",
        "behavior_path": str(tmp_path / "log.mat"),
        "recording": {
            "modality": "imaging",
            "path": str(tmp_path / "a.tif"),
            "raw": False,
            "suite2p": [str(folder) for folder in folders],
        },
    }
    sources = resolve_sources(request, root=tmp_path)
    assert sources.suite2p == [folder / "suite2p" for folder in folders]

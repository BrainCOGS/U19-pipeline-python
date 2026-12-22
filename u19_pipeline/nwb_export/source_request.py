"""Resolve and convert a versioned source snapshot from the NWB queue."""

import os
import re
import shutil
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple

from u19_pipeline.nwb_export.details import set_imaging_details, set_subject_id
from u19_pipeline.nwb_export.source_checks import read_meta

DATA_ROOT = Path("/mnt/cup/braininit/Data")
TIFF_SUFFIXES = {".tif", ".tiff"}
MODALITIES = {"imaging", "electrophysiology"}
RAW_BANDS = ("ap", "lf")
# The NWB Export Jobs page looks for this text to offer the "stopped early" rerun.
INCOMPLETE_IMAGING = "Imaging looks incomplete: "
INCOMPLETE_HINT = ". Pass allow_incomplete to convert what's here anyway."
STOPPED_EARLY_NOTE = (
    "The person who requested this export confirmed that the imaging acquisition was "
    "stopped early. The files alone could not show it: {reason}"
)


class Sources(NamedTuple):
    behavior: Path
    modality: str | None
    recording: Path | None
    tiffs: list[Path]
    # Ephys only: where the sync file carries ViRMEn's pulses when they are on
    # analog inputs, and the analog input with the laser command gate.
    behavior_lines: dict | None = None
    laser_channel: int | None = None
    # What to write: SpikeGLX bands, or ("tiff",) for ScanImage pixels.
    raw: tuple[str, ...] = ()
    sorted_units: dict[str, Path] = {}
    # Several only for a recording whose fields were processed separately.
    suite2p: list[Path] = []
    # The user's word that TIFFs which look incomplete are the whole acquisition.
    stopped_early: bool = False


def _under_root(value: object, root: Path) -> Path:
    if not isinstance(value, (str, Path)):
        raise TypeError("The export request is missing a source path.")
    path = Path(value)
    if not path.is_absolute() or ".." in path.parts or not path.is_relative_to(root):
        raise ValueError("Source paths must stay inside the Data directory.")
    resolved = path.resolve(strict=True)
    if not resolved.is_relative_to(root):
        raise ValueError("Source paths must stay inside the Data directory.")
    return resolved


def _check_recording_tree(folder: Path, root: Path) -> None:
    # scandir reports symlinks from the directory listing, so only links cost a stat.
    pending: list[str | Path] = [folder]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                if entry.is_symlink():
                    if entry.is_dir():
                        raise ValueError(
                            "Recording folders cannot contain linked subdirectories."
                        )
                    _under_root(entry.path, root)
                elif entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)


def _is_channel(value: object) -> bool:
    return type(value) is int and value >= 0


def _ephys_channels(selected: dict) -> tuple[dict | None, int | None]:
    """The analog inputs named in the request, or None for the converter's defaults."""
    lines, laser = selected.get("behavior_lines"), selected.get("laser_channel")
    if lines is not None:
        channels = lines.get("channels") if isinstance(lines, dict) else None
        if (
            not isinstance(channels, (list, tuple))
            or set(lines) != {"source", "channels"}
            or lines["source"] != "analog"
            or len(channels) != 2
            or not all(map(_is_channel, channels))
            or channels[0] == channels[1]
        ):
            raise ValueError(
                "Analog behavior lines need two different input channels (trial, iteration)."
            )
        lines = {"source": "analog", "channels": tuple(channels)}
    if laser is not None and (
        not _is_channel(laser) or laser in (lines or {}).get("channels", ())
    ):
        raise ValueError("The laser command needs its own analog input channel.")
    return lines, laser


def _check_laser_input(recording: Path, lines: dict | None, laser: int | None) -> None:
    """Refuse a laser input that carries the recording's sync, trial or iteration pulses."""
    if laser is None:
        return
    kind, meta = read_meta(recording)
    used = {}
    if kind == "nidq" and meta.get("syncNiChanType", "0") != "0":
        used[int(meta.get("syncNiChan", "0"))] = "sync"
    # The converter reads a OneBox without digital lines from these inputs.
    saved = meta.get("snsXaDwSy", "").split(",")
    if kind == "obx" and lines is None and len(saved) == 3 and int(saved[1]) == 0:
        used.update({1: "trial", 2: "iteration"})
    if laser in used:
        raise ValueError(
            f"The laser input XA{laser} carries the {used[laser]} pulses of this "
            "recording. Choose a different input for the laser."
        )


def _raw_choice(selected: dict) -> tuple[str, ...]:
    """The raw data to write. Requests before version 3 don't say, and mean all of it."""
    imaging = selected["modality"] == "imaging"
    raw = selected.get("raw", True if imaging else list(RAW_BANDS))
    if imaging and type(raw) is bool:
        return ("tiff",) if raw else ()
    if not imaging and isinstance(raw, list) and all(band in RAW_BANDS for band in raw):
        return tuple(band for band in RAW_BANDS if band in raw)
    raise ValueError("The choice of raw data in this export request is not valid.")


def _processed_folder(value: object, root: Path) -> Path:
    folder = _under_root(value, root)
    if folder == root or not folder.is_dir():
        raise ValueError("Choose a folder of processed results.")
    _check_recording_tree(folder, root)
    return folder


def _check_beside_sorting(folder: Path, root: Path) -> None:
    """Check the folders beside a sorting that the converter also reads.

    They are bombcell's results and the IBL step's metrics (``sorting.py`` in
    ``tank_lab_to_nwb.ephys``). SpikeInterface's tables are in the sorting itself.
    """
    for sibling in (*folder.parent.glob("bombcell*"), folder.parent / "ibl_data"):
        if sibling.is_symlink():
            _under_root(sibling, root)
            if sibling.is_dir():
                raise ValueError("Folders beside a sorting cannot be linked.")
        if sibling.is_dir():
            _check_recording_tree(sibling, root)


def _sorted_units(selected: dict, root: Path) -> dict[str, Path]:
    chosen = selected.get("sorted")
    if chosen is None:
        return {}
    if (
        not isinstance(chosen, dict)
        or not chosen
        or not all(re.fullmatch(r"imec\d+", str(probe)) for probe in chosen)
    ):
        raise ValueError("Name one sorter folder for each sorted probe (imec0, ...).")
    folders = {}
    for probe, value in chosen.items():
        folder = _processed_folder(value, root)
        if not (folder / "spike_times.npy").is_file():
            found = [path.parent for path in folder.glob("*/spike_times.npy")]
            if len(found) != 1:
                problem = "holds several sortings" if found else "has no sorting"
                raise ValueError(
                    f"The {probe} folder {problem}. Choose the folder with spike_times.npy."
                )
            [folder] = found
        _check_beside_sorting(folder, root)
        folders[probe] = folder
    return folders


def _suite2p_folders(selected: dict, root: Path) -> list[Path]:
    chosen = selected.get("suite2p")
    if chosen is None:
        return []
    return [
        _suite2p_folder(value, root)
        for value in (chosen if isinstance(chosen, list) else [chosen])
    ]


def _suite2p_folder(value: object, root: Path) -> Path:
    folder = _processed_folder(value, root)
    for pattern in ("plane0", "suite2p/plane0", "*/suite2p/plane0", "*/plane0"):
        found = [path.parent for path in folder.glob(pattern) if path.is_dir()]
        if len(found) == 1:
            return found[0]
        if found:
            raise ValueError("The folder holds several Suite2p outputs. Choose one.")
    raise ValueError("The Suite2p folder has no plane0 folder.")


def resolve_sources(request: dict, *, root: Path = DATA_ROOT) -> Sources:
    if request.get("version") not in (1, 2, 3) or request.get("source") not in {
        "registered_session",
        "manual_paths",
    }:
        raise ValueError("This export request format is unsupported.")
    behavior = _under_root(request.get("behavior_path"), root)
    if not behavior.is_file() or behavior.suffix.lower() != ".mat":
        raise ValueError("Choose a ViRMEn .mat behavior log.")

    selected = request.get("recording")
    if selected is None:
        return Sources(behavior, None, None, [])
    if not isinstance(selected, dict) or selected.get("modality") not in MODALITIES:
        raise ValueError("Choose a supported recording modality.")
    modality = selected["modality"]
    recording = _under_root(selected.get("path"), root)
    if recording == root:
        raise ValueError("Choose a recording within the Data directory.")
    if recording.is_dir():
        _check_recording_tree(recording, root)
    behavior_lines, laser_channel = _ephys_channels(selected)
    raw = _raw_choice(selected)
    stopped_early = selected.get("stopped_early", False)
    if type(stopped_early) is not bool:
        raise ValueError("Confirm that the acquisition was stopped early with true.")
    sorted_units = _sorted_units(selected, root) if modality != "imaging" else {}
    suite2p = _suite2p_folders(selected, root) if modality == "imaging" else []
    if not (raw or sorted_units or suite2p):
        raise ValueError("Choose raw data, processed results, or both.")
    if modality == "electrophysiology":
        if not recording.is_dir():
            raise ValueError("Choose a SpikeGLX recording folder.")
        _check_laser_input(recording, behavior_lines, laser_channel)
        if stopped_early or selected.get("suite2p") is not None:
            raise ValueError(
                "Only imaging recordings have Suite2p output or can be "
                "confirmed as stopped early."
            )
        return Sources(
            behavior,
            modality,
            recording,
            [],
            behavior_lines,
            laser_channel,
            raw,
            sorted_units,
        )
    if behavior_lines or laser_channel is not None:
        raise ValueError("Only SpikeGLX recordings have analog input channels.")
    if selected.get("sorted") is not None:
        raise ValueError("Only SpikeGLX recordings have sorter folders.")
    if raw and suite2p:
        raise ValueError("Raw imaging and Suite2p results are separate exports.")

    if recording.is_file():
        tiffs = [recording] if recording.suffix.lower() in TIFF_SUFFIXES else []
    else:
        original = recording / "originalStacks"
        folder = original if original.is_dir() else recording
        # The folder is resolved and its tree checked, so only links need resolving.
        with os.scandir(folder) as entries:
            tiffs = sorted(
                {
                    _under_root(entry.path, root)
                    if entry.is_symlink()
                    else Path(entry.path)
                    for entry in entries
                    if entry.is_file()
                    and Path(entry.name).suffix.lower() in TIFF_SUFFIXES
                }
            )
    if not tiffs:
        raise ValueError("The selected imaging source contains no ScanImage TIFFs.")
    return Sources(
        behavior,
        modality,
        recording,
        tiffs,
        raw=raw,
        suite2p=suite2p,
        stopped_early=stopped_early,
    )


def session_matches(snapshot: object, key: dict) -> bool:
    """Whether a snapshot's session equals the job's session key.

    The scheduler stores the snapshot through ``json.dumps(..., default=str)``,
    so dates, and numpy integers from DataJoint fetches, arrive as strings.
    Comparing both sides as text keeps those snapshots valid.
    """
    if not isinstance(snapshot, dict):
        return False
    return {field: str(value) for field, value in snapshot.items()} == {
        field: str(value) for field, value in key.items()
    }


def job_output(job: dict, *, queue_schema: str | None, root: Path = DATA_ROOT) -> Path:
    job_id = job.get("nwb_job_id")
    if type(job_id) is not int or job_id <= 0:
        raise ValueError("The export job has an invalid ID.")
    output = job["output_filepath"]
    if queue_schema is None or not re.fullmatch(r"[a-zA-Z0-9_]+", queue_schema):
        raise ValueError("The NWB queue schema name is invalid.")
    directory = root / "Processed" / "NWB"
    path = directory / queue_schema / f"{job_id}.nwb"
    if job["source_request"].get("version") == 1:
        # Keep the UUID filenames written by the original source picker.
        legacy_name = Path(output).name
        if re.fullmatch(r"[0-9a-f]{32}\.nwb", legacy_name):
            path = directory / legacy_name
    if output != str(path) or path.resolve() != path:
        raise ValueError(
            "The export output must stay in the NWB output directory and match the job."
        )
    return path


def upload_label(request: dict | None, session_number: int | None) -> str | None:
    """What sets this file apart from other exports of the same day, for its DANDI name.

    DANDI names a file by subject, session ID and modalities, and the converter's
    session ID is only the date. None means behavior alone, or a session-based job.
    """
    parts = [f"session{session_number}"] if session_number else []
    if selected := (request or {}).get("recording"):
        raw = _raw_choice(selected)
        parts += ["raw"] if raw == ("tiff",) else raw
        if probes := selected.get("sorted"):
            parts += ["units", *sorted(probes)]
        if selected.get("suite2p"):
            parts.append("suite2p")
    return "-".join(parts) or None


def _ensure_disk_space(output: Path, inputs) -> None:
    size = sum(path.stat().st_size for path in inputs)
    if shutil.disk_usage(output.parent).free < size:
        raise OSError(
            f"The NWB output filesystem has less than {size / 1e9:.1f} GB available."
        )


def check_sorted_probes(
    folders: dict[str, Path], probes: list[str], raw: tuple[str, ...] = ()
) -> None:
    """Refuse a sorting of another probe.

    The converter compares channel positions and sample counts, which two probes of
    one recording can share. The folder's path and the file the sorter read name the
    probe (``..._imec0``, ``....imec0.ap.bin``).
    """
    from tank_lab_to_nwb.ephys.sorting import identify_sorter  # type: ignore[ty:import-not-found]  # NWB extra.

    for probe, folder in folders.items():
        if probe not in probes:
            raise ValueError(
                f"The recording has no {probe}; it has {', '.join(probes)}."
            )
        # The last probe in each path is the closest to the data.
        named = {
            found[-1]
            for path in (str(folder), str(identify_sorter(folder)[3]))
            if (found := re.findall(r"imec\d+", path))
        }
        if named - {probe}:
            raise ValueError(
                f"The sorting chosen for {probe} is of {', '.join(sorted(named - {probe}))}."
            )
        if not named and len(probes) > 1:
            raise ValueError(
                f"Nothing in the sorting chosen for {probe} says which probe it is of."
            )
    if folders and raw and set(folders) != set(probes):
        raise ValueError(
            "Raw data with sorted units needs a sorting for every probe "
            f"({', '.join(probes)}). Add the missing ones, or leave out raw data."
        )


def _convert_ephys(
    sources: Sources, output: Path, metadata: dict, session_date: date | None
) -> None:
    from tank_lab_to_nwb.ephys.companions import companions_of  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.convert_session import convert_to_file  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.spikeglx_layout import find_recording  # type: ignore[ty:import-not-found]  # NWB extra.

    raw = find_recording(sources.recording)
    if not raw.probes:
        raise ValueError("The SpikeGLX run has no AP probe files.")
    streams = [
        stream.bin_path
        for probe in raw.probes
        for band, stream in (("ap", probe.ap), ("lf", probe.lf))
        if stream and band in sources.raw
    ]
    if sources.raw and not streams:
        raise ValueError("The SpikeGLX run has no LF files. Include the AP data.")
    spikes = [
        path
        for folder in sources.sorted_units.values()
        for path in folder.glob("spike_*.npy")
    ]
    _ensure_disk_space(output, [*streams, *spikes])
    if not sources.sorted_units:
        _convert_raw_ephys(sources, raw, output, metadata, session_date)
        return
    check_sorted_probes(
        sources.sorted_units, [probe.device for probe in raw.probes], sources.raw
    )
    convert_to_file(
        sources.behavior,
        raw.folder,
        output,
        sources.sorted_units,
        session_date=session_date,
        metadata=metadata,
        raw_bands=sources.raw,
        behavior_lines=sources.behavior_lines,
        companions=(
            None
            if sources.laser_channel is None
            else companions_of(laser_channel=sources.laser_channel)
        ),
    )
    if sources.raw:
        _check_every_probe_is_written(output, sources.sorted_units)


def _check_every_probe_is_written(output: Path, probes) -> None:
    """Refuse a file without the raw data of a probe that was asked for.

    The converter leaves out a probe whose sorting doesn't name its recording and
    doesn't fit the raw voltage. Its note then mentions the units, not the raw data.
    """
    import h5py

    with h5py.File(output) as file:
        written = file["processing/ecephys"]
        missing = sorted(name for name in probes if f"sorting_{name}" not in written)
    if missing:
        raise ValueError(
            f"The sorting of {', '.join(missing)} doesn't say which recording it was "
            "made from, and its spikes don't fit this one, so the file would lack that "
            "probe's raw data too. Choose another sorting, or export the raw data and "
            "the sorted units separately."
        )


def _convert_raw_ephys(
    sources: Sources, raw, output: Path, metadata: dict, session_date: date | None
) -> None:
    """Raw data without units; ``convert_to_file`` writes only the sorted probes.

    The converter has no public function for the tables that say how each iteration was
    timed, or for their check, so this uses its private ones. The pin keeps them stable.
    """
    import h5py
    from pynwb import NWBHDF5IO  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys import verify  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.companions import add_companions, companions_of  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.convert import _add_ecephys_tables  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.probe import add_probe_electrodes  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.raw import add_raw_ephys, verify_raw_ephys  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.session import build_session_sync  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.virmen.convert import build_nwbfile  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.virmen.verify import verify_round_trip  # type: ignore[ty:import-not-found]  # NWB extra.

    sync = build_session_sync(
        raw.folder,
        sources.behavior,
        session_date=session_date,
        behavior_lines=sources.behavior_lines,
    )
    nwbfile = build_nwbfile(sync.session, metadata)
    electrodes = {
        name: add_probe_electrodes(nwbfile, stream.bin_path, location="unknown").rows
        for name, stream in sync.probe_streams.items()
    }
    if not electrodes:
        raise ValueError("No SpikeGLX probes could be aligned to the behavior log.")
    # The corrections refer to these tables, which flag each estimated iteration.
    _add_ecephys_tables(nwbfile, sync, [])
    options = {"raw_folder": raw.folder, "bands": sources.raw}
    add_raw_ephys(nwbfile, sync, electrodes, **options)
    if sources.laser_channel is not None:
        add_companions(
            nwbfile, sync, companions_of(laser_channel=sources.laser_channel)
        )
    with NWBHDF5IO(str(output), "w") as io:
        io.write(nwbfile)
    verify_round_trip(sync.session, output)
    with h5py.File(output) as file:
        verify._check_iterations(file, sync)
        verify._check_estimates(file, sync)
    verify_raw_ephys(output, sync, electrodes, **options)


def _convert_imaging(sources: Sources, output: Path, metadata: dict) -> None:
    from tank_lab_to_nwb.imaging.scanimage import ScanImageError  # type: ignore[ty:import-not-found]  # NWB extra.

    try:
        prepared = _run_imaging_converter(sources, output, metadata)
    except ScanImageError as error:
        reason, hint, _ = str(error).partition(INCOMPLETE_HINT)
        if not hint:
            raise
        raise ValueError(INCOMPLETE_IMAGING + reason) from error
    state, _, reason = prepared.acquisition.completeness.partition(": ")
    if sources.stopped_early and state == "not confirmed":
        import h5py

        # The converter takes no notes from callers, but may have written its own.
        with h5py.File(output, "a") as file:
            general = file["general"]
            notes = [STOPPED_EARLY_NOTE.format(reason=reason)]
            if "notes" in general:
                notes.insert(0, general["notes"].asstr()[()])
                del general["notes"]
            general["notes"] = "\n".join(notes)


def _run_imaging_converter(sources: Sources, output: Path, metadata: dict):
    options = {"metadata": metadata, "allow_incomplete": sources.stopped_early}
    if not sources.suite2p:
        from tank_lab_to_nwb.imaging.convert import convert_session  # type: ignore[ty:import-not-found]  # NWB extra.

        _ensure_disk_space(output, sources.tiffs)
        return convert_session(sources.behavior, sources.tiffs, output, **options)
    from tank_lab_to_nwb.imaging.suite2p import convert_suite2p  # type: ignore[ty:import-not-found]  # NWB extra.

    folders = sources.suite2p
    _ensure_disk_space(
        output, [path for folder in folders for path in folder.glob("plane*/*.npy")]
    )
    return convert_suite2p(
        sources.behavior,
        sources.tiffs,
        folders if len(folders) > 1 else folders[0],
        output,
        **options,
    )


def describe_contents(sources: Sources) -> str:
    """The experiment description of a file, which says only what is known."""
    if sources.modality is None:
        return "ViRMEn behavior session."
    if sources.modality == "imaging":
        what = "Suite2p results of" if sources.suite2p else "raw"
        return f"ViRMEn behavior with {what} two-photon imaging."
    parts = ["raw data"] if sources.raw else []
    parts += ["sorted units"] if sources.sorted_units else []
    return (
        f"ViRMEn behavior with Neuropixels {' and '.join(parts)}. "
        "The brain locations of the electrodes are not recorded."
    )


def convert_sources(
    sources: Sources,
    output: Path,
    *,
    metadata: dict,
    session_date: date | None,
    subject_id: str | None = None,
    imaging: dict | None = None,
) -> float:
    """Write to a temporary file on the destination filesystem, then publish atomically."""
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.resolve() != output:
        raise ValueError("The export output must stay in the NWB output directory.")
    # A worker that was killed leaves its draft, which can be as large as the raw data.
    drafts = f".nwb-{output.stem}-"
    for left in output.parent.glob(f"{drafts}*"):
        shutil.rmtree(left)
    with TemporaryDirectory(prefix=drafts, dir=output.parent) as draft:
        file = Path(draft) / output.name
        if sources.modality == "imaging":
            _convert_imaging(sources, file, metadata)
            set_imaging_details(file, imaging or {})
        elif sources.modality == "electrophysiology":
            _convert_ephys(sources, file, metadata, session_date)
        else:
            from tank_lab_to_nwb.virmen.convert import convert_log  # type: ignore[ty:import-not-found]  # NWB extra.

            convert_log(sources.behavior, file, metadata=metadata)
        if subject_id is not None:
            set_subject_id(file, subject_id)
        size_gb = file.stat().st_size / (1024**3)
        file.replace(output)
    return size_gb

"""Resolve and convert a versioned source snapshot from the NWB queue."""

import os
import re
import shutil
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple

DATA_ROOT = Path("/mnt/cup/braininit/Data")
TIFF_SUFFIXES = {".tif", ".tiff"}
MODALITIES = {"imaging", "electrophysiology"}


class Sources(NamedTuple):
    behavior: Path
    modality: str | None
    recording: Path | None
    tiffs: list[Path]
    # Ephys only: where the sync file carries ViRMEn's pulses when they are on
    # analog inputs, and the analog input with the laser command gate.
    behavior_lines: dict | None = None
    laser_channel: int | None = None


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


def resolve_sources(request: dict, *, root: Path = DATA_ROOT) -> Sources:
    if request.get("version") not in (1, 2) or request.get("source") not in {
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
    if modality == "electrophysiology":
        if not recording.is_dir():
            raise ValueError("Choose a SpikeGLX recording folder.")
        return Sources(behavior, modality, recording, [], behavior_lines, laser_channel)
    if behavior_lines or laser_channel is not None:
        raise ValueError("Only SpikeGLX recordings have analog input channels.")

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
    return Sources(behavior, modality, recording, tiffs)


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


def _ensure_disk_space(output: Path, inputs) -> None:
    size = sum(path.stat().st_size for path in inputs)
    if shutil.disk_usage(output.parent).free < size:
        raise OSError(
            f"The NWB output filesystem has less than {size / 1e9:.1f} GB available."
        )


def _convert_raw_ephys(
    sources: Sources, output: Path, metadata: dict, session_date: date | None
) -> None:
    from pynwb import NWBHDF5IO  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.companions import add_companions, companions_of  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.probe import add_probe_electrodes  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.raw import add_raw_ephys, verify_raw_ephys  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.session import build_session_sync  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.ephys.spikeglx_layout import find_recording  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.virmen.convert import build_nwbfile  # type: ignore[ty:import-not-found]  # NWB extra.
    from tank_lab_to_nwb.virmen.verify import verify_round_trip  # type: ignore[ty:import-not-found]  # NWB extra.

    raw = find_recording(sources.recording)
    if not raw.probes:
        raise ValueError("The SpikeGLX run has no AP probe files.")
    _ensure_disk_space(
        output,
        (
            stream.bin_path
            for probe in raw.probes
            for stream in (probe.ap, probe.lf)
            if stream
        ),
    )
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
    options = {"raw_folder": raw.folder, "bands": ("ap", "lf")}
    add_raw_ephys(nwbfile, sync, electrodes, **options)
    if sources.laser_channel is not None:
        add_companions(
            nwbfile, sync, companions_of(laser_channel=sources.laser_channel)
        )
    with NWBHDF5IO(str(output), "w") as io:
        io.write(nwbfile)
    verify_round_trip(sync.session, output)
    verify_raw_ephys(output, sync, electrodes, **options)


def convert_sources(
    sources: Sources, output: Path, *, metadata: dict, session_date: date | None
) -> float:
    """Write to a temporary file on the destination filesystem, then publish atomically."""
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.resolve() != output:
        raise ValueError("The export output must stay in the NWB output directory.")
    with TemporaryDirectory(prefix=".nwb-", dir=output.parent) as draft:
        file = Path(draft) / output.name
        if sources.modality == "imaging":
            from tank_lab_to_nwb.imaging.convert import convert_session  # type: ignore[ty:import-not-found]  # NWB extra.

            _ensure_disk_space(file, sources.tiffs)
            convert_session(sources.behavior, sources.tiffs, file, metadata=metadata)
        elif sources.modality == "electrophysiology":
            _convert_raw_ephys(sources, file, metadata, session_date)
        else:
            from tank_lab_to_nwb.virmen.convert import convert_log  # type: ignore[ty:import-not-found]  # NWB extra.

            convert_log(sources.behavior, file, metadata=metadata)
        size_gb = file.stat().st_size / (1024**3)
        file.replace(output)
    return size_gb

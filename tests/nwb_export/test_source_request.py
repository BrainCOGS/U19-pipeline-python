"""Source snapshots are checked again on the conversion host."""

from pathlib import Path

import pytest

from u19_pipeline.nwb_export import source_request


def _request(root: Path, **extra) -> dict:
    log = root / "behavior.mat"
    log.touch()
    return {"version": 2, "source": "manual_paths", "behavior_path": str(log), **extra}


def test_manual_behavior_needs_no_session(tmp_path):
    request = _request(tmp_path)
    paths = source_request.resolve_sources(request, root=tmp_path)
    assert paths == source_request.Sources(
        Path(request["behavior_path"]), None, None, []
    )


def test_imaging_uses_original_stack_files(tmp_path):
    folder = tmp_path / "scan"
    original = folder / "originalStacks"
    original.mkdir(parents=True)
    (folder / "split.tif").touch()
    (original / "second.TIFF").touch()
    (original / "first.tif").touch()
    request = _request(tmp_path, recording={"modality": "imaging", "path": str(folder)})
    paths = source_request.resolve_sources(request, root=tmp_path)
    assert paths.tiffs == [original / "first.tif", original / "second.TIFF"]


def test_recording_rejects_symlink_escaping_root(tmp_path):
    root = tmp_path / "Data"
    folder = root / "spikeglx"
    folder.mkdir(parents=True)
    external = tmp_path / "external.bin"
    external.touch()
    (folder / "run.ap.bin").symlink_to(external)
    request = _request(
        root, recording={"modality": "electrophysiology", "path": str(folder)}
    )
    with pytest.raises(ValueError, match="inside the Data directory"):
        source_request.resolve_sources(request, root=root)


def test_output_location_is_derived_from_the_job_id(tmp_path):
    output = tmp_path / "Processed" / "NWB" / "u19_test_nwb_production" / "42.nwb"
    job = {
        "nwb_job_id": 42,
        "output_filepath": str(output),
        "source_request": {"version": 2},
    }
    assert (
        source_request.job_output(
            job, queue_schema="u19_test_nwb_production", root=tmp_path
        )
        == output
    )

    with pytest.raises(ValueError, match="match the job"):
        source_request.job_output(job, queue_schema="u19_nwb_production", root=tmp_path)

    for wrong in (
        tmp_path / "42.nwb",
        output.with_name("43.nwb"),
        output.with_name(f"{'f' * 32}.nwb"),
    ):
        with pytest.raises(ValueError, match="match the job"):
            source_request.job_output(
                {**job, "output_filepath": str(wrong)},
                queue_schema="u19_test_nwb_production",
                root=tmp_path,
            )


def test_version_one_jobs_keep_existing_output_names_without_a_request_id(tmp_path):
    request = _request(tmp_path, version=1)
    output = tmp_path / "Processed" / "NWB" / f"{'a' * 32}.nwb"
    job = {"nwb_job_id": 42, "output_filepath": str(output), "source_request": request}
    assert (
        source_request.job_output(
            job, queue_schema="u19_test_nwb_production", root=tmp_path
        )
        == output
    )
    assert source_request.resolve_sources(request, root=tmp_path).behavior == Path(
        request["behavior_path"]
    )

    with pytest.raises(ValueError, match="NWB output directory"):
        source_request.job_output(
            {**job, "output_filepath": str(tmp_path / output.name)},
            queue_schema="u19_test_nwb_production",
            root=tmp_path,
        )


# The converter's matio dependency sets this deprecated pandas option at import.
@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")
def test_failed_conversion_does_not_publish_partial_output(tmp_path, monkeypatch):
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    from tank_lab_to_nwb.virmen import convert  # type: ignore[ty:import-not-found]  # NWB extra.

    def fail_after_write(_behavior, draft, **_kwargs):
        draft.write_bytes(b"partial")
        raise ValueError("conversion interrupted")

    monkeypatch.setattr(convert, "convert_log", fail_after_write)
    paths = source_request.resolve_sources(_request(tmp_path), root=tmp_path)
    output = tmp_path / "output" / "file.nwb"
    # What a worker killed during this job, and one running another job, leave.
    for name in (".nwb-file-old", ".nwb-7-other"):
        (output.parent / name).mkdir(parents=True)
        (output.parent / name / "file.nwb").write_bytes(b"draft")
    with pytest.raises(ValueError, match="conversion interrupted"):
        source_request.convert_sources(paths, output, metadata={}, session_date=None)
    assert [path.name for path in output.parent.iterdir()] == [".nwb-7-other"]


def _ephys_request(root: Path, **options) -> dict:
    (root / "recording").mkdir(exist_ok=True)
    selected = {"modality": "electrophysiology", "path": str(root / "recording")}
    return _request(root, recording={**selected, **options})


def test_ephys_channels_reach_the_sources(tmp_path):
    """Analog behavior lines and the laser input come from the request."""
    request = _ephys_request(
        tmp_path,
        behavior_lines={"source": "analog", "channels": [1, 2]},
        laser_channel=3,
    )
    sources = source_request.resolve_sources(request, root=tmp_path)
    assert sources.behavior_lines == {"source": "analog", "channels": (1, 2)}
    assert sources.laser_channel == 3

    plain = source_request.resolve_sources(_ephys_request(tmp_path), root=tmp_path)
    assert (plain.behavior_lines, plain.laser_channel) == (None, None)


@pytest.mark.parametrize(
    "options",
    [
        {"behavior_lines": "analog"},
        {"behavior_lines": {"source": "digital", "channels": [1, 2]}},
        {"behavior_lines": {"source": "analog", "channels": [1, 1]}},
        {"behavior_lines": {"source": "analog", "channels": [1]}},
        {"behavior_lines": {"source": "analog", "channels": [-1, 2]}},
        {"behavior_lines": {"source": "analog", "channels": [1, 2], "other": 1}},
        {"laser_channel": "3"},
        {"laser_channel": -1},
        {
            "laser_channel": 1,
            "behavior_lines": {"source": "analog", "channels": [1, 2]},
        },
    ],
)
def test_bad_ephys_channels_are_refused(tmp_path, options):
    with pytest.raises(ValueError, match="channel"):
        source_request.resolve_sources(
            _ephys_request(tmp_path, **options), root=tmp_path
        )


@pytest.mark.parametrize(
    ("kind", "meta", "lines", "refused"),
    [
        (
            "nidq",
            "syncNiChanType=1\nsyncNiChan=0",
            (3, 4),
            {0: "sync", 3: "own", 4: "own"},
        ),
        ("nidq", "syncNiChanType=0\nsyncNiChan=0", None, {}),
        ("obx0.obx", "snsXaDwSy=3,0,1", None, {1: "trial", 2: "iteration"}),
        ("obx0.obx", "snsXaDwSy=8,0,1", (3, 4), {3: "own", 4: "own"}),
        ("obx0.obx", "snsXaDwSy=12,1,1", None, {}),
    ],
)
def test_the_laser_input_carries_no_other_signal(tmp_path, kind, meta, lines, refused):
    """Issue #293: the sync pulses were written as laser pulses."""
    options = {}
    if lines:
        options["behavior_lines"] = {"source": "analog", "channels": list(lines)}
    request = _ephys_request(tmp_path, **options)
    run = tmp_path / "recording"
    (run / f"run_g0_t0.{kind}.meta").write_text(meta)
    for laser in range(6):
        request["recording"]["laser_channel"] = laser
        if laser in refused:
            with pytest.raises(ValueError, match=refused[laser]):
                source_request.resolve_sources(request, root=tmp_path)
        else:
            sources = source_request.resolve_sources(request, root=tmp_path)
            assert sources.laser_channel == laser


def test_imaging_requests_have_no_channels(tmp_path):
    (tmp_path / "a.tif").touch()
    selected = {
        "modality": "imaging",
        "path": str(tmp_path / "a.tif"),
        "laser_channel": 3,
    }
    with pytest.raises(ValueError, match="channel"):
        source_request.resolve_sources(
            _request(tmp_path, recording=selected), root=tmp_path
        )


def _sorting(root: Path, name: str = "run_g0_imec0", log: str = "") -> Path:
    folder = root / "Processed" / name / "job_id_5" / "kilosort4_output"
    folder.mkdir(parents=True)
    (folder / "spike_times.npy").touch()
    (folder / "kilosort4.log").write_text(log)
    return folder


def _suite2p(folder: Path) -> Path:
    (folder / "plane0").mkdir(parents=True)
    return folder


def _resolve(request: dict, root: Path) -> source_request.Sources:
    return source_request.resolve_sources({**request, "version": 3}, root=root)


@pytest.mark.parametrize("version", [1, 2])
def test_older_requests_still_export_all_raw_data(tmp_path, version):
    request = {**_ephys_request(tmp_path), "version": version}
    sources = source_request.resolve_sources(request, root=tmp_path)
    assert sources.raw == ("ap", "lf")
    assert (sources.sorted_units, sources.suite2p, sources.stopped_early) == (
        {},
        [],
        False,
    )


def test_a_request_can_name_sorted_units_without_raw_data(tmp_path):
    """The job folder and the sorter folder in it both name the sorting."""
    folder = _sorting(tmp_path)
    for chosen in (folder, folder.parent):
        request = _ephys_request(tmp_path, raw=[], sorted={"imec0": str(chosen)})
        sources = _resolve(request, tmp_path)
        assert sources.raw == ()
        assert sources.sorted_units == {"imec0": folder}


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"raw": []}, "raw data, processed results"),
        ({"raw": ["ap", "hf"]}, "raw data"),
        ({"raw": "ap"}, "raw data"),
        ({"raw": True}, "raw data"),
        ({"sorted": {}}, "sorter folder"),
        ({"sorted": ["a"]}, "sorter folder"),
        ({"sorted": {"probe0": "a"}}, "sorter folder"),
        ({"suite2p": "a"}, "Suite2p"),
        ({"stopped_early": True}, "imaging"),
    ],
)
def test_bad_ephys_choices_are_refused(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        _resolve(_ephys_request(tmp_path, **options), tmp_path)


def test_sorter_folders_keep_the_root_and_link_checks(tmp_path):
    root = tmp_path / "Data"
    root.mkdir()
    outside = _sorting(tmp_path)

    def resolve(folder: Path):
        return _resolve(
            _ephys_request(root, raw=[], sorted={"imec0": str(folder)}), root
        )

    with pytest.raises(ValueError, match="inside the Data directory"):
        resolve(outside)
    (root / "link").symlink_to(outside)
    with pytest.raises(ValueError, match="inside the Data directory"):
        resolve(root / "link")

    empty = root / "empty"
    empty.mkdir()
    with pytest.raises(ValueError, match=r"spike_times\.npy"):
        resolve(empty)

    # The converter also reads a bombcell folder beside the sorting.
    folder = _sorting(root)
    resolve(folder)
    (folder.parent / "bombcell").symlink_to(outside)
    with pytest.raises(ValueError, match="inside the Data directory"):
        resolve(folder)


@pytest.mark.parametrize("beside", ["ibl_data", "bombcell_out"])
def test_folders_read_beside_a_sorting_are_checked(tmp_path, beside):
    """The converter reads IBL and bombcell tables next to the sorter folder."""
    root = tmp_path / "Data"
    outside = tmp_path / "outside.csv"
    outside.touch()
    root.mkdir()
    folder = _sorting(root)
    request = _ephys_request(root, raw=[], sorted={"imec0": str(folder)})
    companion = folder.parent / beside
    companion.mkdir()
    _resolve(request, root)
    (companion / "cluster_metrics.csv").symlink_to(outside)
    with pytest.raises(ValueError, match="inside the Data directory"):
        _resolve(request, root)

    (companion / "cluster_metrics.csv").unlink()
    companion.rmdir()
    elsewhere = root / "elsewhere"
    elsewhere.mkdir()
    companion.symlink_to(elsewhere)
    with pytest.raises(ValueError, match="linked"):
        _resolve(request, root)


def test_a_linked_table_inside_a_sorting_is_checked(tmp_path):
    root = tmp_path / "Data"
    root.mkdir()
    folder = _sorting(root)
    (folder / "spikeinterface").mkdir()
    (tmp_path / "outside.csv").touch()
    (folder / "spikeinterface" / "quality_metrics.csv").symlink_to(
        tmp_path / "outside.csv"
    )
    request = _ephys_request(root, raw=[], sorted={"imec0": str(folder)})
    with pytest.raises(ValueError, match="inside the Data directory"):
        _resolve(request, root)


def test_a_job_folder_with_two_sortings_is_ambiguous(tmp_path):
    folder = _sorting(tmp_path)
    second = folder.with_name("kilosort3_output")
    second.mkdir()
    (second / "spike_times.npy").touch()
    request = _ephys_request(tmp_path, raw=[], sorted={"imec0": str(folder.parent)})
    with pytest.raises(ValueError, match="several"):
        _resolve(request, tmp_path)


def _imaging_request(root: Path, **options) -> dict:
    (root / "a.tif").touch()
    selected = {"modality": "imaging", "path": str(root / "a.tif")}
    return _request(root, recording={**selected, **options})


def test_a_request_can_name_a_suite2p_folder(tmp_path):
    """The job folder, its output folder and the folder with the planes all work."""
    job = tmp_path / "Processed" / "job_id_7"
    planes = _suite2p(job / "suite2p_output" / "suite2p")
    for chosen in (job, planes.parent, planes):
        request = _imaging_request(tmp_path, raw=False, suite2p=str(chosen))
        sources = _resolve(request, tmp_path)
        assert (sources.raw, sources.suite2p) == ((), [planes])
        assert sources.tiffs == [tmp_path / "a.tif"]  # still needed for the clock

    assert _resolve(_imaging_request(tmp_path), tmp_path).raw == ("tiff",)
    confirmed = _imaging_request(tmp_path, stopped_early=True)
    assert _resolve(confirmed, tmp_path).stopped_early


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"raw": False}, "raw data, processed results"),
        ({"raw": ["ap"]}, "raw data"),
        ({"suite2p": "planes"}, "separate exports"),
        ({"raw": False, "suite2p": "empty"}, "plane"),
        ({"sorted": {"imec0": "planes"}}, "sorter"),
        ({"stopped_early": "yes"}, "stopped early"),
    ],
)
def test_bad_imaging_choices_are_refused(tmp_path, options, message):
    _suite2p(tmp_path / "planes")
    (tmp_path / "empty").mkdir()
    if "suite2p" in options:
        options = {**options, "suite2p": str(tmp_path / options["suite2p"])}
    with pytest.raises(ValueError, match=message):
        _resolve(_imaging_request(tmp_path, **options), tmp_path)


@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")
@pytest.mark.parametrize(
    ("folder", "log", "probes", "message"),
    [
        ("run_g0_imec1", "", ["imec0", "imec1"], "imec1"),
        ("sorting", "'/x/run_g0_t0.imec1.ap.bin'", ["imec0", "imec1"], "imec1"),
        ("run_g0_imec0", "'/x/run_g0_t0.imec1.ap.bin'", ["imec0"], "imec1"),
        ("sorting", "", ["imec0", "imec1"], "which probe"),
        ("run_g0_imec1", "", ["imec1"], "no imec0"),
        ("sorting", "", ["imec0"], None),
        ("run_g0_imec0", "'/x/run_g0_t0.imec0.ap.bin'", ["imec0", "imec1"], None),
    ],
)
def test_a_sorting_must_belong_to_its_probe(tmp_path, folder, log, probes, message):
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    line = (
        f"Sorting [PosixPath({log})]\n 'filename': [PosixPath({log})]," if log else ""
    )
    chosen = {"imec0": _sorting(tmp_path, folder, line)}
    if message is None:
        source_request.check_sorted_probes(chosen, probes)
        return
    with pytest.raises(ValueError, match=message):
        source_request.check_sorted_probes(chosen, probes)


@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")
def test_raw_data_needs_a_sorting_for_every_probe_or_none(tmp_path):
    """The converter writes raw data only for the sorted probes."""
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    chosen = {"imec0": _sorting(tmp_path)}
    source_request.check_sorted_probes(chosen, ["imec0", "imec1"], raw=())
    with pytest.raises(ValueError, match="every probe"):
        source_request.check_sorted_probes(chosen, ["imec0", "imec1"], raw=("lf",))


INCOMPLETE = "a.tif is full, so later files may be missing"


def _fake_imaging(monkeypatch, module: str, name: str) -> list[dict]:
    """Stand in for the converter: refuse incomplete TIFFs unless told otherwise."""
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    from importlib import import_module
    from types import SimpleNamespace

    import h5py
    from tank_lab_to_nwb.imaging.scanimage import ScanImageError  # type: ignore[ty:import-not-found]  # NWB extra.

    calls = []

    def convert(*args, allow_incomplete, metadata):
        calls.append({"args": args, "allow_incomplete": allow_incomplete})
        if not allow_incomplete:
            raise ScanImageError(
                f"{INCOMPLETE}. Pass allow_incomplete to convert what's here anyway."
            )
        with h5py.File(args[-1], "w") as file:
            general = file.create_group("general")
            if name == "convert_suite2p":
                general["notes"] = "The converter's own notes."
        completeness = f"not confirmed: {INCOMPLETE}"
        return SimpleNamespace(acquisition=SimpleNamespace(completeness=completeness))

    monkeypatch.setattr(
        import_module(f"tank_lab_to_nwb.imaging.{module}"), name, convert
    )
    return calls


@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")
@pytest.mark.parametrize("suite2p", [False, True])
def test_stopped_early_is_the_users_word_and_the_file_says_so(
    tmp_path, monkeypatch, suite2p
):
    module = (
        ("suite2p", "convert_suite2p") if suite2p else ("convert", "convert_session")
    )
    calls = _fake_imaging(monkeypatch, *module)
    import h5py

    options = {}
    if suite2p:
        options = {"raw": False, "suite2p": str(_suite2p(tmp_path / "suite2p"))}
    output = tmp_path / "output" / "42.nwb"
    request = _imaging_request(tmp_path, **options)
    with pytest.raises(
        ValueError, match=r"^Imaging looks incomplete: a\.tif is full"
    ) as refused:
        source_request.convert_sources(
            _resolve(request, tmp_path), output, metadata={}, session_date=None
        )
    assert "allow_incomplete" not in str(refused.value)
    assert not output.exists()

    request["recording"]["stopped_early"] = True
    source_request.convert_sources(
        _resolve(request, tmp_path), output, metadata={}, session_date=None
    )
    assert [call["allow_incomplete"] for call in calls] == [False, True]
    if suite2p:
        assert calls[-1]["args"][2] == tmp_path / "suite2p"
    with h5py.File(output) as file:
        notes = file["general/notes"].asstr()[()]
    assert "stopped early" in notes
    assert INCOMPLETE in notes
    assert ("The converter's own notes." in notes) is suite2p


@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")
def test_sorted_units_go_through_the_converters_session_path(tmp_path, monkeypatch):
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    from types import SimpleNamespace

    from tank_lab_to_nwb.ephys import convert_session, spikeglx_layout  # type: ignore[ty:import-not-found]  # NWB extra.

    ap = SimpleNamespace(bin_path=tmp_path / "ap.bin")
    ap.bin_path.touch()
    probe = SimpleNamespace(device="imec0", ap=ap, lf=None)
    run = SimpleNamespace(folder=tmp_path / "recording", probes=(probe,))
    monkeypatch.setattr(spikeglx_layout, "find_recording", lambda _: run)
    calls = []

    def convert(log, raw_folder, path, sorter_folders, **options):
        calls.append((log.name, raw_folder, sorter_folders, options))
        path.touch()

    monkeypatch.setattr(convert_session, "convert_to_file", convert)
    folder = _sorting(tmp_path)
    request = _ephys_request(
        tmp_path, raw=[], sorted={"imec0": str(folder)}, laser_channel=3
    )
    output = tmp_path / "output" / "42.nwb"
    source_request.convert_sources(
        _resolve(request, tmp_path), output, metadata={"lab": "x"}, session_date=None
    )
    [(log, raw_folder, sorter_folders, options)] = calls
    assert (log, raw_folder) == ("behavior.mat", run.folder)
    assert sorter_folders == {"imec0": folder}
    assert options["raw_bands"] == ()
    assert options["metadata"] == {"lab": "x"}
    assert options["companions"].laser_channel == 3

    # This probe has no LF file, so an LF-only export would be empty.
    request["recording"]["raw"] = ["lf"]
    with pytest.raises(ValueError, match="no LF files"):
        source_request.convert_sources(
            _resolve(request, tmp_path), output, metadata={}, session_date=None
        )


@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option")
def test_a_probe_the_converter_leaves_out_takes_no_raw_data_with_it(
    tmp_path, monkeypatch
):
    pytest.importorskip("tank_lab_to_nwb", exc_type=ImportError)
    from types import SimpleNamespace

    import h5py
    from tank_lab_to_nwb.ephys import convert_session, spikeglx_layout  # type: ignore[ty:import-not-found]  # NWB extra.

    names, written = ["imec0", "imec1"], ["imec1"]
    probes = []
    for name in names:
        ap = SimpleNamespace(bin_path=tmp_path / f"{name}.ap.bin")
        ap.bin_path.touch()
        probes.append(SimpleNamespace(device=name, ap=ap, lf=None))
    run = SimpleNamespace(folder=tmp_path / "recording", probes=probes)
    monkeypatch.setattr(spikeglx_layout, "find_recording", lambda _: run)

    def convert(_log, _raw_folder, path, _sorter_folders, **_options):
        with h5py.File(path, "w") as file:
            for name in written:
                file.create_group(f"processing/ecephys/sorting_{name}")

    monkeypatch.setattr(convert_session, "convert_to_file", convert)
    chosen = {name: str(_sorting(tmp_path, f"run_g0_{name}")) for name in names}
    output = tmp_path / "output" / "42.nwb"

    def export(raw):
        request = _ephys_request(tmp_path, raw=raw, sorted=chosen)
        source_request.convert_sources(
            _resolve(request, tmp_path), output, metadata={}, session_date=None
        )

    with pytest.raises(ValueError, match="sorting of imec0 .* lack that probe's raw"):
        export(["ap"])
    assert not output.exists()
    # Without raw data the file's correction says all of it.
    export([])
    written.append("imec0")
    export(["ap"])
    assert output.exists()


IMAGING = {"modality": "imaging"}
EPHYS = {"modality": "electrophysiology"}


@pytest.mark.parametrize(
    ("recording", "number", "label"),
    [
        (None, None, None),
        (None, 0, None),
        (None, 2, "session2"),
        (IMAGING, 0, "raw"),
        ({**IMAGING, "raw": False, "suite2p": "/x"}, 0, "suite2p"),
        ({**IMAGING, "raw": True, "suite2p": ["/x"]}, 0, "raw-suite2p"),
        (EPHYS, 0, "ap-lf"),
        (
            {**EPHYS, "raw": ["ap"], "sorted": {"imec0": "/x"}},
            1,
            "session1-ap-units-imec0",
        ),
        (
            {**EPHYS, "raw": [], "sorted": {"imec1": "/", "imec0": "/"}},
            0,
            "units-imec0-imec1",
        ),
    ],
)
def test_exports_of_one_day_get_their_own_dandi_label(recording, number, label):
    """Issue #290: DANDI's own names have only the subject, the date and modalities."""
    request = {"version": 3, "recording": recording}
    assert source_request.upload_label(request, number) == label


def test_a_session_based_job_has_no_label():
    assert source_request.upload_label(None, 0) is None

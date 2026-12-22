"""Uploads run the pinned dandi code. Only its server is replaced, by ``FakeDandiset``."""

import hashlib
import os
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from u19_pipeline.nwb_export.dandi import upload_client
from u19_pipeline.nwb_export.dandi.upload_client import (
    ChangedFileError,
    DandiUploadClient,
)

pytestmark = pytest.mark.no_db

PATH = "sub-mouse-1/sub-mouse-1_ses-20260224_behavior.nwb"


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _upload(path, *, sandbox=True, sha256=None, **kwargs):
    client = DandiUploadClient(api_key="key", dandiset_id="000123", sandbox=sandbox)
    return client.upload(path, sha256=sha256 or _hash(path), **kwargs)


@pytest.mark.parametrize("key", ["", "   "])
def test_an_api_key_is_needed(key):
    with pytest.raises(ValueError, match="api_key"):
        DandiUploadClient(api_key=key, dandiset_id="000123")


@pytest.mark.parametrize("dandiset", ["", "  "])
def test_a_dandiset_is_needed(dandiset):
    with pytest.raises(ValueError, match="dandiset_id"):
        DandiUploadClient(api_key="key", dandiset_id=dandiset)


def test_a_missing_file_is_reported(tmp_path):
    with pytest.raises(FileNotFoundError, match="NWB file not found"):
        _upload(tmp_path / "gone.nwb", sha256="0" * 64)


@pytest.mark.parametrize("sandbox", [True, False])
@pytest.mark.parametrize("before", [None, "original"])
@pytest.mark.parametrize("error", [None, OSError("network timeout")])
def test_the_key_is_set_for_this_server_only_while_uploading(
    monkeypatch, tmp_path, sandbox, before, error
):
    name, other = "DANDI_SANDBOX_API_KEY", "DANDI_API_KEY"
    if not sandbox:
        name, other = other, name
    monkeypatch.delenv(other, raising=False)
    if before is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, before)

    def send(_client, staged, _label):
        assert os.environ[name] == "key"
        assert other not in os.environ
        assert staged.read_bytes() == b"nwb"
        if error:
            raise error
        return "asset"

    monkeypatch.setattr(DandiUploadClient, "_send", send)
    path = tmp_path / "1.nwb"
    path.write_bytes(b"nwb")
    if error:
        with pytest.raises(RuntimeError, match="DANDI upload failed: network timeout"):
            _upload(path, sandbox=sandbox)
    else:
        assert _upload(path, sandbox=sandbox) == "asset"
    assert os.environ.get(name) == before
    assert path.exists()


def test_a_file_that_changed_since_review_is_refused(monkeypatch, tmp_path):
    monkeypatch.setattr(DandiUploadClient, "_send", pytest.fail)
    path = tmp_path / "1.nwb"
    path.write_bytes(b"nwb")
    with pytest.raises(ChangedFileError, match="changed since review"):
        _upload(path, sha256="0" * 64)


def _staged_in(monkeypatch) -> list[Path]:
    """The folders that hold the files being sent."""
    folders = []

    def send(_client, staged, _label):
        assert staged.read_bytes() == b"nwb"
        folders.append(staged.parent)
        return "asset"

    monkeypatch.setattr(DandiUploadClient, "_send", send)
    return folders


def _no_room(monkeypatch):
    space = SimpleNamespace(free=2)
    monkeypatch.setattr(upload_client.shutil, "disk_usage", lambda _: space)


def test_a_file_is_linked_beside_itself_not_copied(monkeypatch, tmp_path):
    """Issue #293: a copy in /tmp needs room for the whole file there."""
    folders = _staged_in(monkeypatch)
    _no_room(monkeypatch)
    monkeypatch.delenv("NWB_UPLOAD_DIR", raising=False)
    path = tmp_path / "1.nwb"
    path.write_bytes(b"nwb")
    left = tmp_path / ".upload-1-old"  # by a worker that was killed
    left.mkdir()
    _upload(path)
    assert [folder.parent for folder in folders] == [tmp_path]
    assert [item.name for item in tmp_path.iterdir()] == ["1.nwb"]


@pytest.mark.parametrize("configured", [True, False])
def test_a_copy_needs_enough_space(monkeypatch, tmp_path, configured):
    folders = _staged_in(monkeypatch)
    path = tmp_path / "1.nwb"
    path.write_bytes(b"nwb")
    where = tmp_path
    if configured:
        where = tmp_path / "scratch"
        where.mkdir()
        monkeypatch.setenv("NWB_UPLOAD_DIR", str(where))
    else:
        monkeypatch.delenv("NWB_UPLOAD_DIR", raising=False)

        def refuse(*_):
            raise OSError("links are not supported")

        monkeypatch.setattr(upload_client.os, "link", refuse)
    _upload(path)
    assert [folder.parent for folder in folders] == [where]
    _no_room(monkeypatch)
    with pytest.raises(RuntimeError, match="Not enough space to prepare the upload"):
        _upload(path)
    assert len(folders) == 1


class FakeDandiset:
    """A dandiset's draft: what the server stores, and what was sent to it."""

    def __init__(self):
        self.assets = {}
        self.sent = []
        self.instances = []
        self.damage = False

    def get_asset_by_path(self, path):
        from dandi.exceptions import NotFoundError  # type: ignore[ty:import-not-found]  # NWB extra.

        if path not in self.assets:
            raise NotFoundError(path)
        return self.assets[path]

    def add(self, path, etag, size, modified="2020-01-01T00:00:00+00:00"):
        metadata = {
            "digest": {"dandi:dandi-etag": etag},
            "blobDateModified": modified,
        }
        self.assets[path] = SimpleNamespace(
            path=path,
            identifier=str(uuid4()),
            size=size,
            get_raw_metadata=lambda: metadata,
        )


@pytest.fixture
def dandiset(monkeypatch):
    pytest.importorskip("dandi")
    from dandi.dandiapi import DandiAPIClient  # type: ignore[ty:import-not-found]  # NWB extra.
    from dandi.files import NWBAsset  # type: ignore[ty:import-not-found]  # NWB extra.
    from dandi.support.digests import get_digest  # type: ignore[ty:import-not-found]  # NWB extra.

    remote = FakeDandiset()

    class Client:
        def __init__(self, instance):
            remote.instances.append(getattr(instance, "name", instance))

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return None

        def check_schema_version(self):
            pass

        def dandi_authenticate(self):
            assert os.environ["DANDI_SANDBOX_API_KEY"] == "key"

        def get_dandiset(self, identifier, version):
            assert (identifier, version) == ("000123", "draft")
            return remote

    def iter_upload(asset, _dandiset, _metadata, jobs=None, replacing=None):
        remote.sent.append((asset.path, replacing is not None))
        etag = get_digest(asset.filepath, "dandi-etag")
        remote.add(asset.path, "damaged" if remote.damage else etag, asset.size)
        yield {"status": "done"}

    monkeypatch.setattr(
        DandiAPIClient,
        "for_dandi_instance",
        lambda instance, token=None, authenticate=False: Client(instance),
    )
    monkeypatch.setattr(NWBAsset, "iter_upload", iter_upload)
    return remote


@pytest.fixture
def make_nwb(tmp_path):
    def make(name, rate=1.0):
        from pynwb import NWBHDF5IO, NWBFile, TimeSeries  # type: ignore[ty:import-not-found]  # NWB extra.
        from pynwb.behavior import Position, SpatialSeries  # type: ignore[ty:import-not-found]  # NWB extra.
        from pynwb.file import Subject  # type: ignore[ty:import-not-found]  # NWB extra.

        nwb = NWBFile(
            session_description="A session.",
            identifier=name,
            session_start_time=datetime(2026, 2, 24, 12, tzinfo=UTC),
            session_id="20260224",
        )
        nwb.subject = Subject(
            subject_id="mouse_1", species="Mus musculus", sex="F", age="P90D"
        )
        series = SpatialSeries(
            name="place", data=[0.0, 1.0], rate=rate, reference_frame="maze"
        )
        module = nwb.create_processing_module("behavior", "Behavior.")
        module.add(Position(spatial_series=series))
        nwb.add_acquisition(TimeSeries(name="x", data=[0.0], unit="V", rate=rate))
        path = tmp_path / f"{name}.nwb"
        with NWBHDF5IO(path, "w") as io:
            io.write(nwb)
        return path

    return make


def test_a_new_file_is_sent_and_checked(dandiset, make_nwb):
    path = make_nwb("a")
    asset = _upload(path)
    assert dandiset.sent == [(PATH, False)]
    assert asset == dandiset.assets[PATH].identifier
    assert set(dandiset.instances) == {"dandi-sandbox"}


@pytest.mark.parametrize("year", ["2020", "2099"])
def test_a_different_remote_file_is_refused(dandiset, make_nwb, year):
    """Issue #290: an older one was replaced, and a newer one hid that nothing was sent."""
    dandiset.add(PATH, "other-etag", 10, f"{year}-01-01T00:00:00+00:00")
    before = dandiset.assets[PATH]
    with pytest.raises(RuntimeError, match="Dandiset 000123 already has another file"):
        _upload(make_nwb("a"))
    assert dandiset.sent == []
    assert dandiset.assets == {PATH: before}


def test_the_same_remote_file_counts_as_uploaded(dandiset, make_nwb):
    """A worker that died after the upload finds its own file there."""
    path = make_nwb("a")
    asset = _upload(path)
    assert _upload(path) == asset
    assert len(dandiset.sent) == 1


def test_an_upload_that_arrives_damaged_is_not_a_success(dandiset, make_nwb):
    dandiset.damage = True
    with pytest.raises(RuntimeError, match="does not match"):
        _upload(make_nwb("a"))


def test_an_upload_that_never_arrives_is_not_a_success(dandiset, make_nwb, monkeypatch):
    monkeypatch.setattr("dandi.upload.upload", lambda **_: None)
    with pytest.raises(RuntimeError, match="does not match"):
        _upload(make_nwb("a"))


def test_a_file_that_appears_meanwhile_is_not_replaced(dandiset, make_nwb, monkeypatch):
    import dandi.upload  # type: ignore[ty:import-not-found]  # NWB extra.

    real = dandi.upload.upload

    def late(**kwargs):
        dandiset.add(PATH, "other-etag", 10)
        real(**kwargs)

    monkeypatch.setattr(dandi.upload, "upload", late)
    with pytest.raises(RuntimeError, match="already has another file"):
        _upload(make_nwb("a"))
    assert dandiset.sent == []


def test_exports_of_one_session_get_their_own_names(dandiset, make_nwb):
    from dandi.organize import validate_organized_path  # type: ignore[ty:import-not-found]  # NWB extra.

    labels = [None, "ap-lf", "units-imec0", "session2-ap-lf-units-imec0-imec1"]
    for number, label in enumerate(labels):
        _upload(make_nwb(f"file{number}", rate=number + 1.0), label=label)
    paths = [path for path, _ in dandiset.sent]
    names = [path.rpartition("/")[2] for path in paths]
    start = "sub-mouse-1_ses-20260224"
    assert names == [
        f"{start}_behavior.nwb",
        *(f"{start}_desc-{label}_behavior.nwb" for label in labels[1:]),
    ]
    for path in paths:
        assert not validate_organized_path(path, Path(path), Path())

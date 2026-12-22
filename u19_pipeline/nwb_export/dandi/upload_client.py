"""Upload one reviewed NWB file to a dandiset's draft, without replacing anything.

This calls dandi's ``organize`` and ``upload`` directly. NeuroConv's
``automatic_dandi_upload`` names a file by subject and session only, and uploads with
dandi's ``refresh`` policy: another export of the same session replaces the first one,
or is skipped without an error when DANDI's file is newer.

dandi takes the API key from an environment variable, which is set for the duration of
the call. The file is staged as a hard link beside itself, or as a copy when
``NWB_UPLOAD_DIR`` names a folder for that, and the staged file is checked and sent.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


class ChangedFileError(RuntimeError):
    """The file is not the one that was checked and reviewed."""


def sha256_of(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def _copy(path: Path, staged: Path) -> None:
    folder, size = staged.parent, path.stat().st_size
    free = shutil.disk_usage(folder).free
    if free < size:
        raise RuntimeError(
            f"Not enough space to prepare the upload: {folder.parent} has "
            f"{free / 1e9:.1f} GB free and the file has {size / 1e9:.1f} GB. Free some "
            "space, or set NWB_UPLOAD_DIR for the worker, then rerun the job."
        )
    shutil.copy2(path, staged)


@contextmanager
def _staged(path: Path) -> Iterator[Path]:
    """The file in a folder of its own, where dandi can rename it."""
    configured = os.environ.get("NWB_UPLOAD_DIR")
    prefix = f".upload-{path.stem}-"
    parent = Path(configured) if configured else path.parent
    # A worker that was killed leaves its folder.
    for left in parent.glob(f"{prefix}*"):
        shutil.rmtree(left)
    with tempfile.TemporaryDirectory(
        prefix=prefix, dir=parent, ignore_cleanup_errors=True
    ) as folder:
        staged = Path(folder) / path.name
        if configured:
            _copy(path, staged)
        else:
            try:
                os.link(path, staged)
            except OSError:  # not every network share has hard links
                _copy(path, staged)
        yield staged


def _organize(staged: Path, dandiset: Path, label: str | None) -> Path:
    """Move the file to the path DANDI's rules give it in *dandiset*."""
    from dandi.organize import FileOperationMode, organize  # type: ignore[ty:import-not-found]  # NWB extra.

    organize(
        paths=[str(staged)],
        dandiset_path=str(dandiset),
        files_mode=FileOperationMode.MOVE,
        required_fields=["session_id"],
    )
    [path] = dandiset.rglob("*.nwb")
    if label is None:
        return path
    # "desc" follows these in DANDI's file names, and the modalities follow it.
    parts = path.name.split("_")
    before = ("sub-", "ses-", "tis-", "slice-", "cell-")
    at = sum(part.startswith(before) for part in parts)
    if at == len(parts):  # no modalities, so the last part has the extension
        name = f"{path.stem}_desc-{label}{path.suffix}"
    else:
        name = "_".join([*parts[:at], f"desc-{label}", *parts[at:]])
    return path.rename(path.with_name(name))


def _find_asset(dandiset, path: str):
    from dandi.exceptions import NotFoundError  # type: ignore[ty:import-not-found]  # NWB extra.

    try:
        return dandiset.get_asset_by_path(path)
    except NotFoundError:
        return None


class DandiUploadClient:
    """Uploads to one dandiset of the public archive or, with *sandbox*, the sandbox.

    Args:
        api_key:     Decrypted API key for that server.
        dandiset_id: Target dandiset identifier (e.g. ``'000123'``).
        sandbox:     Whether to use the DANDI sandbox.
    """

    API_KEY_ENV_VAR = "DANDI_API_KEY"
    SANDBOX_API_KEY_ENV_VAR = "DANDI_SANDBOX_API_KEY"

    def __init__(self, api_key: str, dandiset_id: str, sandbox: bool = False) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("api_key must be a non-empty string")
        if not dandiset_id or not dandiset_id.strip():
            raise ValueError("dandiset_id must be a non-empty string")

        self._api_key = api_key
        self._dandiset_id = dandiset_id
        self._sandbox = sandbox

    def upload(
        self, local_path: str | Path, *, sha256: str, label: str | None = None
    ) -> str:
        """Upload a local NWB file and return the ID of its DANDI asset.

        The same content already at that path counts as uploaded.

        Args:
            local_path: Path to the local ``.nwb`` file to upload.
            sha256: Hash of the reviewed file. The copy that is sent must match it.
            label: What the file holds, added to its DANDI name as ``desc-<label>``, so
                several exports of one session get different names.

        Raises:
            FileNotFoundError: If *local_path* does not exist.
            ChangedFileError:  If the file is not the one that was reviewed.
            RuntimeError:      If DANDI has another file at that path, the upload fails,
                or what DANDI stored is not the file that was sent.
        """
        path = Path(local_path)
        if not path.exists():
            raise FileNotFoundError(f"NWB file not found: {path}")

        env_var = (
            self.SANDBOX_API_KEY_ENV_VAR if self._sandbox else self.API_KEY_ENV_VAR
        )
        prev_value = os.environ.get(env_var)
        try:
            os.environ[env_var] = self._api_key
            with _staged(path) as staged:
                if sha256_of(staged) != sha256:
                    raise ChangedFileError(
                        f"{path} changed since review. Rerun the job to check it again."
                    )
                return self._send(staged, label)
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError(f"DANDI upload failed: {exc}") from exc
        finally:
            if prev_value is None:
                os.environ.pop(env_var, None)
            else:
                os.environ[env_var] = prev_value

    def _send(self, staged: Path, label: str | None) -> str:
        """Upload the staged file unless DANDI has it, then compare what DANDI stored."""
        from dandi.dandiapi import DandiAPIClient  # type: ignore[ty:import-not-found]  # NWB extra.
        from dandi.support.digests import get_digest  # type: ignore[ty:import-not-found]  # NWB extra.
        from dandi.upload import UploadExisting, upload  # type: ignore[ty:import-not-found]  # NWB extra.

        instance = "dandi-sandbox" if self._sandbox else "dandi"
        folder = staged.parent / "dandiset"
        folder.mkdir()
        (folder / "dandiset.yaml").write_text(
            f"identifier: DANDI:{self._dandiset_id}\n"
        )
        organized = _organize(staged, folder, label)
        path = organized.relative_to(folder).as_posix()
        content = (get_digest(organized, "dandi-etag"), organized.stat().st_size)

        with DandiAPIClient.for_dandi_instance(instance, token=self._api_key) as client:
            dandiset = client.get_dandiset(self._dandiset_id, "draft")
            asset = _find_asset(dandiset, path)
            existed = asset is not None
            if not existed:
                try:
                    upload(
                        paths=[organized],
                        existing=UploadExisting.ERROR,
                        dandi_instance=instance,
                    )
                except FileExistsError:
                    existed = True  # Someone else added it after the check above.
                asset = _find_asset(dandiset, path)
            if asset is not None:
                digests = asset.get_raw_metadata().get("digest", {})
                if (digests.get("dandi:dandi-etag"), asset.size) == content:
                    return asset.identifier
        if existed:
            raise RuntimeError(
                f"Dandiset {self._dandiset_id} already has another file at {path}. "
                "Remove it on DANDI or choose another dandiset, then rerun the job."
            )
        raise RuntimeError(
            f"What dandiset {self._dandiset_id} has at {path} does not match the file "
            "that was sent. Check it on DANDI, then rerun the job."
        )

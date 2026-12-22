"""Build the MATLAB sync goldens.

    python -m golden.build_goldens synthetic --matlab-repo ~/U19-pipeline-matlab   (run from tests/)
    python -m golden.build_goldens real --matlab-repo ~/U19-pipeline-matlab --out $U19_SYNC_GOLDEN_DIR

``synthetic`` writes the cases of ``cases.py`` to a scratch folder, runs ``make_imaging_golden.m`` on them and
stores ``data/<case>.npz`` (checked in) plus ``data/trial_fully_imaged.npz``. ``real`` does the same for the
sessions in ``REAL_SESSIONS``: it links each session's TIFFs (or the first n) and its behavior log into
``<out>/inputs/<name>/`` and writes ``<out>/<name>.npz``; the tests read them when ``U19_SYNC_GOLDEN_DIR`` is set.

MATLAB runs either directly (``--matlab matlab``) or, on u19ha, through the R2024b rootfs of
``/data/scratch/ct5868/matlab_docker`` (the default), with every input folder mounted read-only.
The U19-pipeline-matlab checkout must include PR #72 (trialFullyImaged).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import TypedDict

import numpy as np
from scipy.io import loadmat, savemat

from . import cases

HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
MATLAB_DOCKER = Path("/data/scratch/ct5868/matlab_docker")
VIRMEN_CLASSES = Path.home() / "ViRMEn" / "experiments" / "classes"

FRAME_FIELDS = (
    "sync_im_frame",
    "sync_im_frame_global",
    "sync_behav_block_by_im_frame",
    "sync_behav_trial_by_im_frame",
    "sync_behav_iter_by_im_frame",
)
SPAN_FIELDS = (
    "sync_im_frame_span_by_behav_block",
    "sync_im_frame_span_by_behav_trial",
    "sync_im_frame_span_by_behav_iter",
)

_CUP = Path("/mnt/cup/braininit/Data/Raw")


class RealSession(TypedDict):
    tiffs: Path
    log: Path
    first: int | None


REAL_SESSIONS: dict[str, RealSession] = {
    f"ef932_20260807_{n}tif": {
        "tiffs": _CUP / "imaging/efonseca/efonseca_ef932_act131/20260807_g1/08072026",
        "log": Path(
            "/mnt/bucket/scratch/ct5868/curated_neuro_data/behavior/efonseca/efonseca_ef932_act131/20260807_g1/"
            "Session_z_LSTT_Active_TrialStructure_World_Recording_EF_182-Imaging-Rig1_efonseca_ef932_act131_20260807_1.mat"
        ),
        "first": n,
    }
    for n in (1, 20, 45)
} | {
    "ef505_20261021": {
        "tiffs": _CUP / "imaging/efonseca/efonseca_ef505_act133/20261021_g0/10212026",
        "log": _CUP / "behavior/efonseca/efonseca_ef505_act133/20261021_g0/"
        "Session_LSTT_Active_World_EF_182-Imaging-Rig1_efonseca_ef505_act133_20261021_0.mat",
        "first": None,
    },
}


class Matlab:
    """Runs ``make_imaging_golden`` on a job, mapping host paths to the paths MATLAB sees."""

    def __init__(self, command, docker_dir):
        self.command = command
        self.docker_dir = docker_dir
        self.mounts = {}  # host folder -> container folder

    def path(self, host):
        host = Path(host).resolve()
        if self.command:
            return str(host)
        for folder, inside in self.mounts.items():
            if host.is_relative_to(folder):
                return str(inside / host.relative_to(folder))
        inside = Path("/mnt/golden") / f"m{len(self.mounts)}"
        folder = host if host.is_dir() else host.parent
        self.mounts[folder] = inside
        return self.path(host)

    def run(self, job, work):
        job_file = work / "job.json"
        job_file.write_text(json.dumps(job, indent=1))
        self.batch(
            f"addpath('{self.path(HERE)}'); make_imaging_golden('{self.path(job_file)}')",
            work,
        )

    def batch(self, batch, work):
        """Run MATLAB code; ``work`` is the one writable folder."""
        if self.command:
            subprocess.run([*self.command.split(), "-batch", batch], check=True)
            return
        d = self.docker_dir
        uid = f"{os.getuid()}:{os.getgid()}"
        volumes = [
            f"{d}/rootfs_r2024b:/r",
            "/proc:/r/proc:ro",
            "/sys:/r/sys:ro",
            "/dev:/r/dev",
            "/dev/shm:/r/dev/shm",
            f"{d}/tmp:/r/tmp",
            f"{d}/passwd:/r/etc/passwd:ro",
            f"{d}/home:/r/home/me",
            "/etc/resolv.conf:/r/etc/resolv.conf:ro",
            "/etc/hosts:/r/etc/hosts:ro",
            "/mnt/cup/u19_dj/network.lic:/r/lic/network.lic:ro",
        ]
        # make_imaging_golden writes next to the job, so the work folder is the one writable mount
        for folder, inside in sorted(self.mounts.items(), key=lambda m: str(m[1])):
            mode = "rw" if folder == work.resolve() else "ro"
            volumes.append(f"{folder}:/r{inside}:{mode}")
        # The production getSyncInfo.mexa64 links libtiff.so.5; the rootfs has only libtiff.so.6, whose
        # soname bump (libtiff 4.5) kept the LIBTIFF_4.0 symbols getSyncInfo uses. Point .5 at MATLAB's own .6.
        lib = work / "lib"
        lib.mkdir(exist_ok=True)
        if not (lib / "libtiff.so.5").is_symlink():
            (lib / "libtiff.so.5").symlink_to(
                "/opt/matlab/R2024b/bin/glnxa64/libtiff.so.6"
            )
        shell = f'cd /tmp && LD_LIBRARY_PATH={self.path(work)}/lib /opt/matlab/R2024b/bin/matlab -batch "{batch}"'
        command = ["docker", "run", "--rm", "--network", "host", "--pid", "host"]
        for volume in volumes:
            command += ["-v", volume]
        command += [
            "mariadb:10.11",
            "chroot",
            f"--userspec={uid}",
            "/r",
            "/usr/bin/env",
            "-i",
            "HOME=/home/me",
            "PATH=/usr/bin:/bin",
            "MLM_LICENSE_FILE=/lic/network.lic",
            "KMP_AFFINITY=disabled",
            "/bin/bash",
            "-c",
            shell,
        ]
        subprocess.run(command, check=True)


def _git_commit(repo):
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _strings(cell):
    return np.array([str(np.squeeze(x)) for x in np.ravel(cell)], dtype=str)


def to_npz(mat_file, npz_file, **extra):
    """MATLAB output -> .npz without pickles. A cell of spans becomes ``<field>__rows`` (every row) and
    ``<field>__lens`` (rows per cell, 0 for an empty one)."""
    m = loadmat(mat_file, squeeze_me=False)
    out = {key: np.asarray(value) for key, value in extra.items()}
    out["tiffs"] = _strings(m["tiffs"])
    out["warnings"] = (
        _strings(m["warnings"]) if m["warnings"].size else np.array([], dtype=str)
    )
    for key in ("error_identifier", "error_message"):
        out[key] = np.array(str(np.squeeze(m[key])) if m[key].size else "")
    out["gsi_acquisition"] = m["gsi_acquisition"].ravel().astype(np.int64)
    out["gsi_epoch"] = m["gsi_epoch"].astype(float)
    out["gsi_nframes"] = m["gsi_nframes"].ravel().astype(np.int64)
    out["gsi_frame_time"] = m["gsi_frame_time"].ravel().astype(float)
    out["gsi_sync_time"] = m["gsi_sync_time"].ravel().astype(float)
    out["gsi_data"] = m["gsi_data"].astype(np.int64)
    if not out["error_message"]:
        for field in FRAME_FIELDS:
            out[field] = m[field].ravel().astype(np.int64)
        for field in SPAN_FIELDS:
            cells = [
                np.asarray(c, dtype=float).reshape(-1, 2) for c in np.ravel(m[field])
            ]
            out[f"{field}__lens"] = np.array([len(c) for c in cells], dtype=np.int64)
            out[f"{field}__rows"] = (
                np.concatenate(cells) if cells else np.zeros((0, 2))
            ).astype(np.int64)
    np.savez_compressed(npz_file, **out)  # type: ignore[ty:invalid-argument-type]  # Fixture keys name arrays, not options.


def build_synthetic(matlab, matlab_repo, work):
    sessions = []
    for case in cases.CASES.values():
        tiffs, log = cases.build(case, work / case.name)
        sessions.append(
            {
                "name": case.name,
                "tiffs": [matlab.path(t) for t in tiffs],
                "log": matlab.path(log),
                "out": matlab.path(work) + f"/{case.name}.mat",
            }
        )
    functions = cases.function_cases()
    fields = (
        "iterTime",
        "frames",
        "frameTime",
        "syncTime",
        "syncIter",
        "frameAcq",
        "framePeriod",
    )
    savemat(
        work / "functions_in.mat",
        {
            "cases": np.array(
                [{f: c[f] for f in fields} for c in functions], dtype=object
            )
        },
    )
    job = {
        "matlab_repo": matlab.path(matlab_repo),
        "extra_path": [],
        "sessions": sessions,
        "functions": {
            "in": matlab.path(work / "functions_in.mat"),
            "out": matlab.path(work) + "/functions_out.mat",
        },
    }
    matlab.run(job, work)

    commit = _git_commit(matlab_repo)
    DATA.mkdir(exist_ok=True)
    for case in cases.CASES.values():
        to_npz(
            work / f"{case.name}.mat",
            DATA / f"{case.name}.npz",
            matlab_commit=commit,
            doc=case.doc,
        )
    imaged = loadmat(work / "functions_out.mat")["imaged"].ravel().astype(bool)
    out = {
        "matlab_commit": np.array(commit),
        "names": np.array([c["name"] for c in functions]),
    }
    for c, result in zip(functions, imaged, strict=True):
        out[f"{c['name']}__imaged"] = np.array(result)
        out[f"{c['name']}__doc"] = np.array(c["doc"])
        for f in fields:
            out[f"{c['name']}__{f}"] = np.asarray(c[f], dtype=float)
    np.savez_compressed(DATA / "trial_fully_imaged.npz", **out)  # type: ignore[ty:invalid-argument-type]  # Fixture keys name arrays, not options.


def build_real(matlab, matlab_repo, work, out_dir, names):
    inputs = out_dir / "inputs"
    sessions = []
    for name in names:
        spec = REAL_SESSIONS[name]
        tiffs = sorted(spec["tiffs"].glob("*.tif"))[: spec["first"]]
        folder = inputs / name
        if folder.exists():
            shutil.rmtree(folder)
        folder.mkdir(parents=True)
        for tiff in tiffs:
            (folder / tiff.name).symlink_to(tiff)
        (folder / "log.mat").symlink_to(spec["log"])
        sessions.append(
            {
                "name": name,
                "tiffs": [matlab.path(t) for t in tiffs],
                "log": matlab.path(spec["log"]),
                "out": matlab.path(work) + f"/{name}.mat",
            }
        )
    classes = [matlab.path(VIRMEN_CLASSES)] if VIRMEN_CLASSES.is_dir() else []
    matlab.run(
        {
            "matlab_repo": matlab.path(matlab_repo),
            "extra_path": classes,
            "sessions": sessions,
        },
        work,
    )
    commit = _git_commit(matlab_repo)
    for name in names:
        to_npz(work / f"{name}.mat", out_dir / f"{name}.npz", matlab_commit=commit)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("which", choices=["synthetic", "real"])
    parser.add_argument(
        "--matlab-repo", type=Path, required=True, help="U19-pipeline-matlab checkout"
    )
    parser.add_argument(
        "--matlab",
        help="MATLAB command, e.g. 'matlab'; default: the u19ha docker rootfs",
    )
    parser.add_argument("--docker-dir", type=Path, default=MATLAB_DOCKER)
    parser.add_argument(
        "--out",
        type=Path,
        default=os.environ.get("U19_SYNC_GOLDEN_DIR"),
        help="for real",
    )
    parser.add_argument(
        "--session",
        action="append",
        choices=sorted(REAL_SESSIONS),
        help="for real; default all",
    )
    parser.add_argument(
        "--work",
        type=Path,
        help="scratch folder (default: a temporary one, removed after)",
    )
    args = parser.parse_args(argv)

    matlab = Matlab(args.matlab, args.docker_dir)
    work = args.work or Path(
        tempfile.mkdtemp(
            prefix="sync-golden-", dir=args.out if args.which == "real" else None
        )
    )
    work.mkdir(parents=True, exist_ok=True)
    work = work.resolve()
    matlab.path(work)  # mount it first, writable
    try:
        if args.which == "synthetic":
            build_synthetic(matlab, args.matlab_repo.resolve(), work)
        else:
            if not args.out:
                parser.error("real needs --out or U19_SYNC_GOLDEN_DIR")
            build_real(
                matlab,
                args.matlab_repo.resolve(),
                work,
                args.out.resolve(),
                args.session or sorted(REAL_SESSIONS),
            )
    finally:
        if not args.work:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()

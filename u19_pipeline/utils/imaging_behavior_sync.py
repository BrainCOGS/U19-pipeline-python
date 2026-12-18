"""Imaging<->behavior synchronization (a port of the MATLAB pipeline).

The code lives in the ``u19-alignment`` package (``packages/u19-alignment``),
which depends only on numpy so that tools outside this pipeline, such as the
NWB converter, can use it without datajoint. This module re-exports its names
under their old paths and keeps what needs scipy: :func:`load_behavior_log`
and the command line.

* :mod:`u19_alignment.i2c`: I2C packet decoding.
* :mod:`u19_alignment.imaging.headers`: :func:`parse_scanimage_sync`, a port of
  ``getSyncInfo`` (U19-pipeline-matlab/utils/imagingSync/getSyncInfo.cpp).
* :mod:`u19_alignment.imaging.labels`: :func:`sync_imaging_behavior`, a port of
  ``imaging_pipeline.SyncImagingBehavior.makeTuples``.
* :mod:`u19_alignment.imaging.clock`: :func:`frame_times_on_behavior_clock`
  (warns on failed quality checks and skips packets the log doesn't hold;
  the NWB converter calls the same fit strictly).

To replace :func:`parse_scanimage_sync` in tests, patch
``u19_alignment.imaging.labels.parse_scanimage_sync``, which is the name
:func:`sync_imaging_behavior` calls.
"""

import numpy as np
from u19_alignment._util import _as_list  # noqa: F401
from u19_alignment.i2c import (  # noqa: F401
    _RE_I2C,
    _RE_I2C_PACKET,
    I2C_DTYPE,
    I2C_VALUES_PER_PACKET,
    decode_i2c_bytes,
    find_i2c_packets,
)
from u19_alignment.imaging.clock import (  # noqa: F401
    _REJECT_FLOOR_SECONDS,
    _REJECT_MADS,
    behavior_times_by_page,
    frame_times_on_behavior_clock,
)
from u19_alignment.imaging.headers import (  # noqa: F401
    _RE_ACQ,
    _RE_EPOCH,
    _RE_FILE_ACQ,
    _RE_FRAME_TS,
    FileSyncInfo,
    parse_scanimage_sync,
)
from u19_alignment.imaging.labels import (  # noqa: F401
    MIN_BEHAVIOR_SECS,
    split_vec,
    sync_imaging_behavior,
    trial_fully_imaged,
)

# The old names of the rejection constants.
_OUTLIER_MADS, _OUTLIER_FLOOR_S = _REJECT_MADS, _REJECT_FLOOR_SECONDS


def _trial_fully_imaged(
    trial, frames, frame_time, sync_time, sync_iter, frame_acq, frame_period
):
    """:func:`trial_fully_imaged` for a log ``trial`` struct (the old signature)."""
    return trial_fully_imaged(
        trial.time, frames, frame_time, sync_time, sync_iter, frame_period, frame_acq
    )


def _decode_i2c_bytes(byte_str):
    """The old private decoder: any whole number of uint16 values, as getSyncInfo reads them."""
    return decode_i2c_bytes(byte_str, strict=False)


def load_behavior_log(mat_path):
    """Load a ViRMEn behavior .mat file and return the ``log`` struct."""
    from scipy.io import loadmat

    mat = loadmat(str(mat_path), squeeze_me=True, struct_as_record=False)
    return mat["log"]


def _main(argv=None):
    import argparse

    parser = argparse.ArgumentParser(
        description="Synchronize ScanImage TIFF(s) with a ViRMEn behavior log."
    )
    parser.add_argument("tif_files", nargs="+", help="TIFF files in acquisition order")
    parser.add_argument("--behavior-mat", help="ViRMEn behavior .mat file")
    args = parser.parse_args(argv)

    log = load_behavior_log(args.behavior_mat) if args.behavior_mat else None
    sync = sync_imaging_behavior(args.tif_files, log)
    if sync is None:
        return

    n = sync["sync_im_frame"].size
    blk = sync["sync_behav_block_by_im_frame"]
    tri = sync["sync_behav_trial_by_im_frame"]
    itr = sync["sync_behav_iter_by_im_frame"]
    print(f"{len(sync['files'])} file(s), {n} frames")
    print(
        f"frames with behavior info: {np.count_nonzero(blk > 0)} "
        f"({100 * np.count_nonzero(blk > 0) / n:.1f}%)"
    )
    for b in np.unique(blk[blk > 0]):
        t_in_b = tri[blk == b]
        print(
            f"  block {b}: trials {t_in_b.min()}-{t_in_b.max()}, "
            f"frames {np.flatnonzero(blk == b)[0] + 1}-{np.flatnonzero(blk == b)[-1] + 1}"
        )
    for span, label in [(sync["sync_im_frame_span_by_behav_trial"][:5], "trial")]:
        for i, s in enumerate(span):
            print(
                f"  {label} {i + 1} frame span: {s.tolist() if s.size else '(not imaged)'}"
            )
    if log is not None:
        ts, slope, offset, res = frame_times_on_behavior_clock(sync, log)
        # one fit per acquisition and ViRMEn run; arrays when there are several
        for s, o, r in zip(
            np.atleast_1d(slope), np.atleast_1d(offset), np.atleast_1d(res), strict=True
        ):
            print(
                f"behavior-clock fit: slope={s:.9f}, offset={o:.3f}s, "
                f"residual std={r * 1000:.1f} ms"
            )
        print(f"frame 1 behavior time: {ts[0]:.3f}s, last: {ts[-1]:.3f}s")
        retained = np.flatnonzero(blk > 0)
        if retained.size:
            first = retained[0]
            print(
                f"iteration {itr[first]} of trial {tri[first]} is the first synced frame"
            )


if __name__ == "__main__":
    _main()

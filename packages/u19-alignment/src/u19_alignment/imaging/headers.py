"""Per-frame sync fields of ScanImage TIFF headers.

Port of ``getSyncInfo`` (U19-pipeline-matlab/utils/imagingSync/getSyncInfo.cpp),
with tifffile instead of a libtiff MEX: parses each ScanImage TIFF frame's
ImageDescription tag and extracts ``acquisitionNumbers``, ``epoch``,
``frameTimestamps_sec`` and the first ``I2CData`` packet of each frame, as
``getSyncInfo`` does. It also keeps every packet (:attr:`FileSyncInfo.packets`)
for the clock fit, which uses them all.

Reading TIFFs needs the ``tiff`` extra (tifffile).
"""

import re
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np

from u19_alignment.i2c import I2C_VALUES_PER_PACKET, decode_i2c_bytes, find_i2c_packets

_RE_ACQ = re.compile(r"acquisitionNumbers = (\S+)")
_RE_FRAME_TS = re.compile(r"frameTimestamps_sec = (\S+)")
_RE_EPOCH = re.compile(r"epoch = \[([^\]]*)\]")
# acquisition number in a ScanImage file name, e.g. ``..._00002_00001.tif``
_RE_FILE_ACQ = re.compile(r"_([0-9]+)_[0-9]+\.[^.]+$")


@dataclass
class FileSyncInfo:
    """Per-TIFF-file synchronization info (output of ``getSyncInfo``)."""

    movie_file: str
    acquisition: int
    epoch: datetime  # wall clock time of frame-clock zero
    frame_time: np.ndarray  # frameTimestamps_sec, one per frame
    sync_time: np.ndarray  # I2C packet timestamp per frame, NaN if none
    block: np.ndarray  # per-frame block number, 0 if no packet
    trial: np.ndarray  # per-frame trial number, 0 if no packet
    iteration: np.ndarray  # per-frame iteration number, 0 if no packet
    num_frames: int = 0
    clock_time: np.ndarray = field(default=None)  # absolute frame times (datetime64)
    # Every I2C packet of the file, not only each frame's first: a table (dict of
    # arrays) with frame_index (0-based, in this file), timestamp (same clock as
    # frame_time), block, trial and iteration. None when not read from a TIFF.
    packets: dict = field(default=None)

    def __post_init__(self):
        self.num_frames = len(self.frame_time)


def parse_scanimage_sync(tif_path, *, strict=False):
    """Extract per-frame sync metadata from a ScanImage TIFF.

    Port of getSyncInfo.cpp: for every frame (TIFF page) read the
    ImageDescription tag and pull out the frame timestamp and the *first*
    I2C packet, if any.  Frames without a packet get sync_time = NaN and
    block/trial/iteration = 0. Every packet also goes into
    :attr:`FileSyncInfo.packets`.

    By default this accepts what getSyncInfo accepts: packets of any whole
    number of uint16 values (the first three are block, trial, iteration)
    and unreadable packet text is skipped; a later packet of a frame that
    can't be decoded is left out of ``packets``. ``strict=True`` applies the
    decoder's checks (:mod:`u19_alignment.i2c`) to every packet.
    """
    import tifffile

    tif_path = str(tif_path)
    n_values = None
    frame_time, sync_time, data_rows = [], [], []
    packet_rows = []  # (frame_index, timestamp, block, trial, iteration)
    acquisition, epoch = None, None

    with tifffile.TiffFile(tif_path) as tif:
        for i_page, page in enumerate(tif.pages):
            desc = page.description

            if i_page == 0:
                m = _RE_ACQ.search(desc)
                acquisition = int(float(m.group(1))) if m else 0
                m = _RE_EPOCH.search(desc)
                if not m:
                    raise ValueError(f"Failed to parse epoch in frame 1 of {tif_path}")
                y, mo, d, h, mi, s = [float(x) for x in m.group(1).split()]
                epoch = datetime(
                    int(y),
                    int(mo),
                    int(d),
                    int(h),
                    int(mi),
                    int(s),
                    int(round((s % 1) * 1e6)),
                )

            m = _RE_FRAME_TS.search(desc)
            if not m:
                raise ValueError(
                    f"Failed to parse frameTimestamps_sec "
                    f"in frame {i_page + 1} of {tif_path}"
                )
            frame_time.append(float(m.group(1)))

            packets = find_i2c_packets(desc, strict=strict)
            if packets:
                # MATLAB getSyncInfo retains only the first packet of a frame
                ts, byte_str = packets[0]
                values = decode_i2c_bytes(byte_str, strict=strict)
                if n_values is None:
                    n_values = len(values)
                elif len(values) != n_values:
                    raise ValueError(
                        f"Inconsistent number of I2CData entries {len(values)} "
                        f"(expected {n_values}) in frame {i_page + 1} of {tif_path}"
                    )
                sync_time.append(float(ts))
                data_rows.append(values)
                if values.size >= I2C_VALUES_PER_PACKET:
                    packet_rows.append((i_page, float(ts), *values[:3].tolist()))
            else:
                sync_time.append(np.nan)
                data_rows.append(None)
            for ts, byte_str in packets[1:]:
                try:
                    extra = decode_i2c_bytes(byte_str, strict=strict)
                except ValueError:
                    if strict:
                        raise
                    continue
                if extra.size >= I2C_VALUES_PER_PACKET:
                    packet_rows.append((i_page, float(ts), *extra[:3].tolist()))

    n_frames = len(frame_time)
    if n_values is None:
        # no I2C packet in the whole file
        block = trial = iteration = np.zeros(n_frames, dtype=np.int64)
    else:
        if n_values < I2C_VALUES_PER_PACKET:
            raise ValueError(
                f"I2C packets in {tif_path} carry {n_values} values; "
                f"expected at least {I2C_VALUES_PER_PACKET} "
                f"(block, trial, iteration)"
            )
        data = np.zeros((n_frames, n_values), dtype=np.int64)
        for i, row in enumerate(data_rows):
            if row is not None:
                data[i] = row
        block, trial, iteration = data[:, 0], data[:, 1], data[:, 2]

    columns = list(zip(*packet_rows, strict=True)) or [()] * 5
    packet_table = {
        name: np.array(column, dtype="float64" if name == "timestamp" else "int64")
        for name, column in zip(
            ("frame_index", "timestamp", "block", "trial", "iteration"),
            columns,
            strict=True,
        )
    }

    return FileSyncInfo(
        movie_file=tif_path,
        acquisition=acquisition,
        epoch=epoch,
        frame_time=np.asarray(frame_time),
        sync_time=np.asarray(sync_time),
        block=block.copy(),
        trial=trial.copy(),
        iteration=iteration.copy(),
        packets=packet_table,
    )


def stitched_packets(files):
    """One packet table for consecutive files, with ``frame_index`` over all their frames.

    Uses every packet when the files carry them (:attr:`FileSyncInfo.packets`),
    otherwise each frame's first packet, from the per-frame fields.
    """
    if all(f.packets is not None for f in files):
        tables, offset = [], 0
        for f in files:
            tables.append(
                dict(f.packets, frame_index=f.packets["frame_index"] + offset)
            )
            offset += f.num_frames
        return {name: np.concatenate([t[name] for t in tables]) for name in tables[0]}
    sync_time = np.concatenate([f.sync_time for f in files])
    has = np.flatnonzero(~np.isnan(sync_time))
    return dict(
        frame_index=has,
        timestamp=sync_time[has],
        block=np.concatenate([f.block for f in files])[has],
        trial=np.concatenate([f.trial for f in files])[has],
        iteration=np.concatenate([f.iteration for f in files])[has],
    )

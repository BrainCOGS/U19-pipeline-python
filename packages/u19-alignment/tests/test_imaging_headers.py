"""parse_scanimage_sync on a small synthetic ScanImage TIFF."""

from datetime import datetime

import numpy as np
import pytest
from u19_alignment.imaging.headers import parse_scanimage_sync

tifffile = pytest.importorskip("tifffile")


def _description(i, packets):
    lines = [
        f"frameTimestamps_sec = {0.1 * i:.6f}",
        "acquisitionNumbers = 2",
        "epoch = [2026 8 7 10 0 1.5]",
    ]
    body = " ".join(f"{{{t}, [{b}]}}" for t, b in packets)
    lines.append(f"I2CData = {{{body}}}")
    return "\n".join(lines)


def test_first_packet_of_each_frame(tmp_path):
    path = tmp_path / "scan_00002_00001.tif"
    frames = [
        [],
        [("0.105", "1,0,1,0,1,0"), ("0.11", "1,0,1,0,2,0")],
        [("0.21", "1,0,1,0,3,0")],
    ]
    with tifffile.TiffWriter(path) as tif:
        for i, packets in enumerate(frames):
            tif.write(
                np.zeros((4, 4), dtype=np.int16),
                description=_description(i, packets),
                metadata=None,
                contiguous=False,
            )

    info = parse_scanimage_sync(path)

    assert info.acquisition == 2
    assert info.epoch == datetime(2026, 8, 7, 10, 0, 1, 500000)
    assert info.num_frames == 3
    np.testing.assert_allclose(info.frame_time, [0.0, 0.1, 0.2])
    np.testing.assert_allclose(info.sync_time, [np.nan, 0.105, 0.21])
    np.testing.assert_array_equal(info.block, [0, 1, 1])
    np.testing.assert_array_equal(info.trial, [0, 1, 1])
    np.testing.assert_array_equal(info.iteration, [0, 1, 3])

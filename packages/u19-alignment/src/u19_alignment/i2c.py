"""Decoding the I2C packets that ViRMEn sends to ScanImage.

The I2C payload is produced on the ViRMEn side by
``updateDAQSyncSignals([block, trial, iteration])`` (ViRMEn/experiments/
common/updateDAQSyncSignals.m), which bit-bangs the three values over two
NI-DAQ digital lines (ViRMEn/experiments/daq/nidaqI2C.cpp).  ScanImage
receives them on its I2C input and stamps each packet into the header of the
frame being acquired when it arrived.  Each value is a little-endian uint16,
so a packet is 6 bytes: ``[block, trial, iteration]``.
"""

import re

import numpy as np

I2C_DTYPE = np.dtype("<u2")  # matches getSyncInfo(..., 'uint16') in MATLAB
I2C_VALUES_PER_PACKET = 3  # [block, trial, iteration]

_RE_I2C = re.compile(r"I2CData = (\{.*)")
_RE_I2C_PACKET = re.compile(r"\{([0-9.eE+-]+)\s*,\s*\[([^\]]*)\]\}")


def find_i2c_packets(description):
    """All I2C packets in one frame's ImageDescription, in header order.

    Returns a list of ``(timestamp, byte_str)`` string pairs, empty when the
    frame has no ``I2CData`` field or no packet in it.
    """
    m = _RE_I2C.search(description)
    return _RE_I2C_PACKET.findall(m.group(1)) if m else []


def decode_i2c_bytes(byte_str):
    """Decode one I2C packet's byte list into (block, trial, iteration).

    ScanImage prints the raw bytes, e.g. ``[1,0,1,0,83,2]`` (older versions
    use spaces as separators).  The values are little-endian uint16.
    """
    raw = np.array(
        [int(b) for b in re.split(r"[\s,]+", byte_str.strip()) if b], dtype=np.uint8
    )
    if raw.size % I2C_DTYPE.itemsize:
        raise ValueError(
            f"I2C packet has {raw.size} bytes, not a multiple of {I2C_DTYPE.itemsize}"
        )
    return raw.view(I2C_DTYPE).astype(np.int64)

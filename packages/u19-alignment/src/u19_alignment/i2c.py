"""Decoding the I2C packets that ViRMEn sends to ScanImage.

The I2C payload is produced on the ViRMEn side by
``updateDAQSyncSignals([block, trial, iteration])`` (ViRMEn/experiments/
common/updateDAQSyncSignals.m), which bit-bangs the three values over two
NI-DAQ digital lines (ViRMEn/experiments/daq/nidaqI2C.cpp).  ScanImage
receives them on its I2C input and stamps each packet into the header of the
frame being acquired when it arrived.  Each value is a little-endian uint16,
so a packet is 6 bytes: ``[block, trial, iteration]``.

Strictness: ViRMEn always sends exactly three values, so by default a packet
must be exactly 6 bytes and every packet in a frame's ``I2CData`` field must
parse; anything else means a damaged header or a different sender and is an
error. ``strict=False`` keeps what MATLAB's ``getSyncInfo`` accepts (any whole
number of uint16 values, unparseable text skipped), which the port of the
DataJoint sync (:func:`u19_alignment.imaging.headers.parse_scanimage_sync`)
uses.
"""

import re

import numpy as np

I2C_DTYPE = np.dtype("<u2")  # matches getSyncInfo(..., 'uint16') in MATLAB
I2C_VALUES_PER_PACKET = 3  # [block, trial, iteration]
I2C_PACKET_BYTES = I2C_VALUES_PER_PACKET * I2C_DTYPE.itemsize

_RE_I2C = re.compile(r"I2CData = (\{.*)")
_RE_I2C_PACKET = re.compile(r"\{([0-9.eE+-]+)\s*,\s*\[([^\]]*)\]\}")


def find_i2c_packets(description, *, strict=True):
    """All I2C packets in one frame's ImageDescription, in header order.

    Returns a list of ``(timestamp, byte_str)`` string pairs, empty when the
    frame has no ``I2CData`` field or no packet in it. With ``strict``, a
    packet that can't be read (a ``[`` that isn't part of a
    ``{time, [bytes]}`` packet) is a ``ValueError`` instead of being skipped.
    """
    m = _RE_I2C.search(description)
    if not m:
        return []
    text = m.group(1)
    found = _RE_I2C_PACKET.findall(text)
    if strict and len(found) != text.count("["):
        raise ValueError(f"can't read I2CData {text!r}")
    return found


def decode_i2c_bytes(byte_str, *, strict=True):
    """Decode one I2C packet's byte list into (block, trial, iteration).

    ScanImage prints the raw bytes, e.g. ``[1,0,1,0,83,2]`` (older versions
    use spaces as separators).  The values are little-endian uint16. With
    ``strict`` the packet must be exactly 6 bytes; otherwise any whole number
    of values is decoded (an odd byte count is still an error).
    """
    raw = np.array(
        [int(b) for b in re.split(r"[\s,]+", byte_str.strip()) if b], dtype=np.uint8
    )
    if strict and raw.size != I2C_PACKET_BYTES:
        raise ValueError(
            f"I2C packet has {raw.size} bytes, expected {I2C_PACKET_BYTES}: "
            f"[{byte_str}]"
        )
    if raw.size % I2C_DTYPE.itemsize:
        raise ValueError(
            f"I2C packet has {raw.size} bytes, not a multiple of {I2C_DTYPE.itemsize}"
        )
    return raw.view(I2C_DTYPE).astype(np.int64)

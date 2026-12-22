"""Compatibility functions for the original lenient ScanImage I2C API."""

from u19_alignment.i2c import I2C_DTYPE
from u19_alignment.i2c import I2C_VALUES_PER_PACKET
from u19_alignment.i2c import decode_i2c_bytes as _decode_i2c_bytes
from u19_alignment.i2c import find_i2c_packets

__all__ = [
    "I2C_DTYPE",
    "I2C_VALUES_PER_PACKET",
    "decode_i2c_bytes",
    "find_i2c_packets",
    "parse_i2c_packets",
]


def decode_i2c_bytes(byte_str):
    """Decode a packet with any whole number of uint16 values."""
    return _decode_i2c_bytes(byte_str, strict=False)


def parse_i2c_packets(description):
    """Return all readable packet timestamps and values in arrival order."""
    return [
        (float(timestamp), decode_i2c_bytes(byte_str))
        for timestamp, byte_str in find_i2c_packets(description or "", strict=False)
    ]

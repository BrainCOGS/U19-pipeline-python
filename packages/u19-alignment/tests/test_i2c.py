import numpy as np
import pytest
from u19_alignment.i2c import decode_i2c_bytes, find_i2c_packets


@pytest.mark.parametrize(
    "byte_str", ["1,0,1,0,83,2", " 1 0 1 0 83 2 ", "1, 0, 1, 0, 83, 2"]
)
def test_decode_reads_little_endian_uint16(byte_str):
    np.testing.assert_array_equal(decode_i2c_bytes(byte_str), [1, 1, 2 * 256 + 83])


def test_decode_keeps_extra_values():
    np.testing.assert_array_equal(decode_i2c_bytes("1,0,2,0,3,0,4,0"), [1, 2, 3, 4])


def test_decode_rejects_an_odd_byte_count():
    with pytest.raises(ValueError, match="not a multiple of 2"):
        decode_i2c_bytes("1,0,1")


def test_find_packets_in_header_order():
    desc = (
        "frameTimestamps_sec = 1.5\n"
        "I2CData = {{1.49, [1,0,2,0,3,0]} {1.51, [1,0,2,0,4,0]}}\n"
    )
    assert find_i2c_packets(desc) == [("1.49", "1,0,2,0,3,0"), ("1.51", "1,0,2,0,4,0")]


@pytest.mark.parametrize("desc", ["frameTimestamps_sec = 1.5\n", "I2CData = {}\n"])
def test_find_packets_without_any(desc):
    assert find_i2c_packets(desc) == []

"""ScanImage TIFFs built by hand, with no project data.

Trimmed from tank-lab-to-nwb's ``tests/synthetic_tiff.py`` (branch
``building-nwb-converter``, a82d89e). Changes: ``description`` takes the
acquisition number, and ``write_acquisition`` takes each frame's time, so one
session can hold several acquisitions with their own epochs.
"""

import json

import numpy as np
import tifffile

FRAME_PERIOD = 0.02


def software():
    values = {
        "SI.VERSION_MAJOR": "2022",
        "SI.hChannels.channelSave": "1",
        "SI.hRoiManager.linesPerFrame": "3",
        "SI.hRoiManager.mroiEnable": "false",
        "SI.hRoiManager.pixelsPerLine": "4",
        "SI.hRoiManager.scanFramePeriod": str(FRAME_PERIOD),
        "SI.hRoiManager.scanFrameRate": str(1 / FRAME_PERIOD),
        "SI.hScan2D.logFramesPerFile": "Inf",
        "SI.hStackManager.actualNumSlices": "1",
        "SI.hStackManager.framesPerSlice": "1",
    }
    return "\n".join(f"{key} = {value}" for key, value in values.items()) + "\n"


def artist(pixels=(4, 3), size=(8.0, 8.0)):
    scanfields = {
        "pixelResolutionXY": list(pixels),
        "sizeXY": list(size),
        "centerXY": [0, 0],
    }
    return json.dumps(
        {
            "RoiGroups": {
                "imagingRoiGroup": {
                    "rois": {"name": "ROI 0", "zs": [10], "scanfields": scanfields}
                }
            }
        }
    )


def frame_pixels(frame_number, rows=3, cols=4):
    """Every pixel differs across frames and positions, and some are negative, as in real data."""
    return (
        np.arange(rows * cols, dtype="int64").reshape(rows, cols) * 7
        + frame_number * 30
        - 500
    ).astype("int16")


def i2c(*packets):
    """The I2CData text for (time, (block, trial, iteration)) packets."""
    if not packets:
        return "{}"
    parts = []
    for time, values in packets:
        data = ",".join(str(byte) for byte in np.array(values, dtype="<u2").tobytes())
        parts.append(f"{{{time:.9f}, [{data}]}}")
    return "{" + " ".join(parts) + " }"


def description(frame_number, *, time, epoch, acquisition=1, i2c_text="{}"):
    return (
        f"frameNumbers = {frame_number}\n"
        f"acquisitionNumbers = {acquisition}\n"
        f"frameNumberAcquisition = {frame_number}\n"
        f"frameTimestamps_sec = {time:.9f}\n"
        f"acqTriggerTimestamps_sec = {-0.000075165 if frame_number == 1 else -1.0:.9f}\n"
        "nextFileMarkerTimestamps_sec = -1.000000000\n"
        "endOfAcquisition = 0\n"
        "endOfAcquisitionMode = 0\n"
        "dcOverVoltage = 0\n"
        f"epoch = {epoch}\n"
        "auxTrigger0 = []\nauxTrigger1 = []\nauxTrigger2 = []\nauxTrigger3 = []\n"
        f"I2CData = {i2c_text}\n"
    )


def write_acquisition(
    folder,
    times,
    *,
    epoch,
    acquisition=1,
    frames_per_file=100,
    packets=None,
    stem="synth",
):
    """Write one acquisition split across files and return the paths.

    ``times`` holds each frame's frameTimestamps_sec; ``packets`` maps a 1-based frame number to its
    (time, (block, trial, iteration)) packets. Files are named ``{stem}_{acquisition:05d}_{file:05d}.tif``,
    as ScanImage names them.
    """
    packets = packets or {}
    paths = []
    for file_index, start in enumerate(range(0, len(times), frames_per_file), start=1):
        path = folder / f"{stem}_{acquisition:05d}_{file_index:05d}.tif"
        with tifffile.TiffWriter(path, bigtiff=True) as writer:
            for position, number in enumerate(
                range(start + 1, min(start + frames_per_file, len(times)) + 1)
            ):
                text = description(
                    number,
                    time=times[number - 1],
                    epoch=epoch,
                    acquisition=acquisition,
                    i2c_text=i2c(*packets.get(number, ())),
                )
                writer.write(
                    frame_pixels(number),
                    description=text,
                    software=software() if position == 0 else None,
                    extratags=[(315, "s", 0, artist(), True)] if position == 0 else [],
                    contiguous=False,
                    metadata=None,
                )
        paths.append(path)
    return paths

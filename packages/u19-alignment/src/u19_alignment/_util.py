"""Helpers for MATLAB data as scipy loads it."""

from datetime import datetime

import numpy as np


def _as_list(x):
    """scipy squeeze_me collapses length-1 struct arrays; always get a list."""
    return [x] if np.ndim(x) == 0 else list(x)


def _datevec_to_datetime(values):
    """A MATLAB datevec ``[y, mo, d, h, mi, s]`` as a datetime, to the microsecond."""
    y, mo, d, h, mi, s = (float(x) for x in values)
    return datetime(  # noqa: DTZ001 - source and legacy fields are timezone-naive
        int(y), int(mo), int(d), int(h), int(mi), int(s), round((s % 1) * 1e6)
    )

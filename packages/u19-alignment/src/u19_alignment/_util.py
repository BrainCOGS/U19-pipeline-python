"""Helpers for the ViRMEn behavior ``log`` struct as scipy loads it."""

import numpy as np


def _as_list(x):
    """scipy squeeze_me collapses length-1 struct arrays; always get a list."""
    return [x] if np.ndim(x) == 0 else list(x)

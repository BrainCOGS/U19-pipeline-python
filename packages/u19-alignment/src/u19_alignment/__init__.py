"""Behavior-to-recording alignment for the BrainCOGS U19 pipeline.

Pure functions over arrays and plain mappings. This package depends only on
numpy and never imports datajoint or ``u19_pipeline``.

Submodules:

* :mod:`u19_alignment.i2c`: decoding the I2C packets ViRMEn sends to ScanImage.
* :mod:`u19_alignment.imaging.headers`: per-frame sync fields of ScanImage TIFFs.
* :mod:`u19_alignment.imaging.clock`: imaging-clock -> behavior-clock fit.
* :mod:`u19_alignment.imaging.labels`: per-frame behavior labels and frame spans.
"""

__version__ = "0.1.0"

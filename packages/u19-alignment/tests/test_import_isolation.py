"""u19_alignment must import without datajoint or u19_pipeline.

The NWB converter depends on this package; datajoint 0.14 reads a local
config at import and pulls in pymysql, and u19_pipeline imports datajoint.
"""

import subprocess
import sys

MODULES = [
    "u19_alignment",
    "u19_alignment.i2c",
    "u19_alignment.behavior",
    "u19_alignment.ephys.pulses",
    "u19_alignment.ephys.clock",
    "u19_alignment.imaging",
    "u19_alignment.imaging.headers",
    "u19_alignment.imaging.clock",
    "u19_alignment.imaging.labels",
]
FORBIDDEN = ["datajoint", "u19_pipeline", "pymysql", "scipy", "tifffile", "bitstring"]


def test_importing_the_package_loads_neither_datajoint_nor_u19_pipeline():
    code = (
        "import importlib, sys\n"
        f"for m in {MODULES!r}:\n"
        "    importlib.import_module(m)\n"
        f"print(sorted(m for m in {FORBIDDEN!r} if m in sys.modules))\n"
    )
    # -I: no cwd or PYTHONPATH on sys.path, so a checkout's u19_pipeline
    # directory can't be picked up by accident.
    out = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
    )
    assert out.stdout.strip() == "[]", out.stdout

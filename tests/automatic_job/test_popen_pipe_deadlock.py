"""Popen with captured output must not be wait()ed before communicate().

``p.wait()`` on a process whose stdout/stderr go to a pipe blocks forever once the
child fills the pipe buffer (about 64 KB on Linux): the child waits for someone to
read, Python waits for the child to exit. ``communicate()`` reads and waits.
"""

import ast
import importlib
from pathlib import Path
import subprocess
import sys
import threading
import types
import warnings

import pytest

REPO = Path(__file__).resolve().parents[2]
PACKAGE = REPO / "u19_pipeline"


def _captures_output(call):
    """A subprocess.Popen(...) call with stdout= or stderr= set to a PIPE."""
    func = call.func
    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
    if name != "Popen":
        return False
    for keyword in call.keywords:
        if keyword.arg in ("stdout", "stderr"):
            value = keyword.value
            if isinstance(value, ast.Attribute) and value.attr == "PIPE":
                return True
    return False


def _waits_on_pipes(path):
    """(line, variable) for each p.wait() on a Popen whose output is captured."""
    with warnings.catch_warnings():
        # Some modules have invalid escape sequences ("\d"); not what this checks
        warnings.simplefilter("ignore", SyntaxWarning)
        tree = ast.parse(path.read_text(), filename=str(path))
    found = []
    for func in ast.walk(tree):
        if not isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        piped = set()
        for node in ast.walk(func):
            if (
                isinstance(node, ast.Assign)
                and isinstance(node.value, ast.Call)
                and _captures_output(node.value)
            ):
                piped.update(t.id for t in node.targets if isinstance(t, ast.Name))
        for node in ast.walk(func):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "wait"
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in piped
            ):
                found.append((node.lineno, node.func.value.id))
    return found


def test_detector_finds_the_pattern(tmp_path):
    bad = tmp_path / "bad.py"
    bad.write_text(
        "import subprocess\n"
        "def f():\n"
        "    p = subprocess.Popen(['x'], stdout=subprocess.PIPE)\n"
        "    p.wait()\n"
        "    return p.communicate()\n"
        "def g():\n"
        "    p = subprocess.Popen(['cp', 'a', 'b'])\n"
        "    return p.wait()\n"
    )
    assert _waits_on_pipes(bad) == [(4, "p")]


@pytest.mark.parametrize(
    "path", sorted(PACKAGE.rglob("*.py")), ids=lambda p: str(p.relative_to(REPO))
)
def test_no_wait_before_reading_pipes(path):
    assert _waits_on_pipes(path) == [], (
        f"{path.relative_to(REPO)} calls wait() on a Popen with captured output; "
        "use communicate(), which reads the pipes while it waits"
    )


# The real thing: queue_slurm_file with an sbatch that writes more than a pipe holds.

BIG = 1_000_000  # bytes on each of stdout and stderr


@pytest.fixture
def sc(monkeypatch):
    pytest.importorskip("element_interface")  # comes from the "pipeline" extra
    dj = pytest.importorskip("datajoint")
    custom = dict(dj.config.get("custom") or {}, root_data_dir="/tmp/root")
    custom.pop("spock_ephys_env", None)
    monkeypatch.setitem(dj.config, "custom", custom)
    params_config = types.ModuleType("params_config")
    vars(params_config).update(
        system_process={"COMPLETED": 1, "SUCCESS": 0, "ERROR": -1}
    )
    modules = (
        "u19_pipeline.automatic_job.slurm_creator",
        "u19_pipeline.automatic_job.clusters_paths_and_transfers",
    )
    monkeypatch.setitem(
        sys.modules, "u19_pipeline.automatic_job.params_config", params_config
    )
    for name in modules:
        monkeypatch.delitem(sys.modules, name, raising=False)
    module = importlib.import_module(modules[0])
    monkeypatch.setattr(module, "is_this_spock", lambda: False)
    yield module
    for name in modules:
        sys.modules.pop(name, None)


def test_queue_slurm_file_with_a_lot_of_output(sc, monkeypatch):
    started = []
    real_popen = subprocess.Popen

    def popen(command, **kwargs):
        # Instead of ssh ... sbatch: print the job line, then fill both pipes
        script = (
            "import sys\n"
            "sys.stdout.write('Submitted batch job 123\\n')\n"
            f"sys.stdout.write('x' * {BIG}); sys.stderr.write('y' * {BIG})\n"
        )
        p = real_popen([sys.executable, "-c", script], **kwargs)
        started.append(p)
        return p

    monkeypatch.setattr(sc.subprocess, "Popen", popen)
    result = []
    params = {
        "recording_modality": "electrophysiology",
        "process_repository": "BrainCogsEphysSorters",
        "process_cluster": "spock",
        "process_script": "main_script.py",
    }
    thread = threading.Thread(
        target=lambda: result.append(
            sc.queue_slurm_file(
                7, params, "raw", "proc", "electrophysiology", "/s.slurm"
            )
        ),
        daemon=True,
    )
    thread.start()
    thread.join(timeout=20)
    if thread.is_alive():
        for p in started:
            p.kill()
        thread.join(timeout=5)
        pytest.fail(
            "queue_slurm_file hung: it waits for sbatch before reading its output"
        )
    (returncode, job_id, error) = result[0]
    assert returncode == 0
    assert job_id.startswith("123")

"""The cron wrappers and their failure handler (cron_failure_handler.sh).

Each wrapper is run for real in bash, with u19prod's home swapped for a temporary
one and python/git/conda replaced by stubs.
"""

import importlib.util
from pathlib import Path
import re
import shutil
import subprocess
import sys
import types

import pytest

REPO = Path(__file__).resolve().parents[2]
HANDLER_DIR = REPO / "u19_pipeline" / "automatic_job"
HANDLER = HANDLER_DIR / "cron_failure_handler.sh"
PROD_HOME = "/home/u19prod@pu.win.princeton.edu"
WRAPPERS = sorted(
    p
    for p in (REPO / "u19_pipeline").rglob("*.sh")
    if p != HANDLER and "cron_failure_handler.sh" in p.read_text()
)

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

# u19prod's .bashrc on u19proc prints this (`killall ssh-agent` with no agent
# running) and leaves a nonzero status behind.
BASHRC = """\
echo 'ssh-agent: no process found' >&2
false
conda() { echo "conda $*" >> "$STUB_LOG"; }
"""


def _stub(path, body):
    path.write_text(f"#!/bin/bash\n{body}\n")
    path.chmod(0o755)


@pytest.fixture
def prod(tmp_path):
    """A fake u19prod home, stub bin directory and notifier stub."""
    home = tmp_path / "home"
    (home / "Datajoint_projs" / "U19-pipeline_python").mkdir(parents=True)
    (home / ".bashrc").write_text(BASHRC)
    (home / ".bash_profile").write_text("")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "stub.log"
    _stub(
        bin_dir / "python",
        'echo "python $*" >> "$STUB_LOG"; exit "${PYTHON_STATUS:-0}"',
    )
    _stub(bin_dir / "git", 'echo "git $*" >> "$STUB_LOG"')
    notifier = tmp_path / "notifier"
    _stub(notifier, 'echo "notify $*" >> "$STUB_LOG"')
    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "HOME": str(home),
        "STUB_LOG": str(log),
        "CRON_NOTIFICATION_PYTHON": str(notifier),
    }
    return types.SimpleNamespace(home=home, bin=bin_dir, log=log, env=env, tmp=tmp_path)


def run_wrapper(wrapper, prod, **env):
    script = wrapper.read_text().replace(PROD_HOME, str(prod.home))
    script, n = re.subn(
        r"^CRON_FAILURE_HELPER_DIR=.*$",
        f'CRON_FAILURE_HELPER_DIR="{HANDLER_DIR}"',
        script,
        flags=re.MULTILINE,
    )
    assert n == 1, wrapper
    copy = prod.tmp / wrapper.name
    copy.write_text(script)
    result = subprocess.run(
        ["bash", str(copy)],
        env={**prod.env, **env},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    calls = prod.log.read_text().splitlines() if prod.log.exists() else []
    return result, calls


def test_wrappers_found():
    assert len(WRAPPERS) >= 9


@pytest.mark.parametrize("wrapper", WRAPPERS, ids=lambda p: p.name)
def test_startup_file_errors_are_not_job_failures(wrapper, prod):
    """A nonzero status inside .bashrc must not abort the job or report a failure."""
    result, calls = run_wrapper(wrapper, prod)
    assert result.returncode == 0, result.stderr
    assert not [c for c in calls if c.startswith("notify")], calls
    assert "conda activate U19-pipeline_python_env3" in calls
    assert any(c.startswith("python ") for c in calls), calls


@pytest.mark.parametrize("wrapper", WRAPPERS, ids=lambda p: p.name)
def test_job_failures_are_reported(wrapper, prod):
    result, calls = run_wrapper(wrapper, prod, PYTHON_STATUS="3")
    assert result.returncode == 3
    notify = [c for c in calls if c.startswith("notify")]
    assert len(notify) == 1, calls
    assert f"{wrapper.name} 3 python" in notify[0]
    assert f"Cron job {wrapper.name} failed (exit 3): python" in result.stderr


def pick_python(prod, **env):
    environment = {**prod.env, **env}
    environment.pop("CRON_NOTIFICATION_PYTHON")
    result = subprocess.run(
        ["bash", "-c", f'source "{HANDLER}"; cron_failure_python'],
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    return result.stdout.split("\n")[:-1]


def _env_python(root, has_datajoint=True):
    python = root / "bin" / "python"
    python.parent.mkdir(parents=True)
    _stub(python, f"exit {0 if has_datajoint else 1}")
    return python


def test_explicit_notification_python_wins(prod):
    environment = {**prod.env}
    result = subprocess.run(
        ["bash", "-c", f'source "{HANDLER}"; cron_failure_python'],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == environment["CRON_NOTIFICATION_PYTHON"]


def test_active_conda_env_python_is_used(prod):
    python = _env_python(prod.tmp / "env")
    assert pick_python(prod, CONDA_PREFIX=str(prod.tmp / "env")) == [str(python)]


def test_home_conda_env_python_is_used(prod):
    python = _env_python(prod.home / "miniconda3" / "envs" / "U19-pipeline_python_env3")
    assert pick_python(prod) == [str(python)]


def test_python_without_datajoint_falls_back_to_uv(prod):
    """The reported failure: the only Python found had no datajoint."""
    _env_python(prod.tmp / "env", has_datajoint=False)
    _stub(prod.bin / "uv", "exit 0")
    assert pick_python(prod, CONDA_PREFIX=str(prod.tmp / "env")) == [
        "uv",
        "run",
        "--no-project",
        "--with",
        "datajoint==0.14.10",
        "python",
    ]


def test_webhook_in_environment_needs_no_datajoint(prod):
    _stub(prod.bin / "uv", "exit 0")
    _stub(prod.bin / "python3", "exit 0")
    assert pick_python(prod, DEV_NOTIFICATIONS_WEBHOOK="https://example.invalid") == [
        "python3"
    ]


def test_datajoint_pin_matches_pyproject():
    pyproject = (REPO / "pyproject.toml").read_text()
    pin = re.search(r'CRON_FAILURE_DATAJOINT_PIN="([^"]+)"', HANDLER.read_text()).group(
        1
    )
    assert f'"{pin}"' in pyproject


@pytest.fixture
def notification(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "cron_failure_notification", HANDLER_DIR / "cron_failure_notification.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.chdir(REPO)  # lookup_webhook changes directory
    return module


@pytest.mark.parametrize(
    "rows", [[("https://hooks.example/one",)], [], [("a",), ("b",)]]
)
def test_lookup_webhook_needs_only_datajoint(notification, monkeypatch, rows):
    queries = []

    class Cursor:
        def fetchall(self):
            return rows

    class Conn:
        def query(self, sql, args=()):
            queries.append((sql, args))
            return Cursor()

    fake_dj = types.SimpleNamespace(
        config={"custom": {"database.prefix": "u19_"}}, conn=lambda: Conn()
    )
    monkeypatch.setitem(sys.modules, "datajoint", fake_dj)
    # u19_pipeline imports scipy and astropy, which the uv fallback doesn't install.
    monkeypatch.setitem(sys.modules, "u19_pipeline", None)

    if len(rows) == 1:
        assert notification.lookup_webhook() == "https://hooks.example/one"
    else:
        with pytest.raises(LookupError):
            notification.lookup_webhook()
    assert queries == [
        (
            "SELECT webhook_url FROM `u19_lab`.`#slack_webhooks` WHERE webhook_name = %s",
            ("dev_notifications",),
        )
    ]

"""The cron wrappers and their failure handler (cron_failure_handler.sh).

Each wrapper is run for real in bash, with u19prod's home swapped for a temporary
one and python/git/conda replaced by stubs.
"""

import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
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
    _stub(bin_dir / "uv", 'echo "uv $*" >> "$STUB_LOG"')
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


# Every cron wrapper in the package, whether or not it uses the failure handler.
ALL_WRAPPERS = sorted((REPO / "u19_pipeline").rglob("call_*.sh"))


def test_all_wrappers_found():
    assert len(ALL_WRAPPERS) >= 13


# The old-log deletion wrapper is left as it is for now (#258): with the script
# name fixed it would start deleting logs under ~/log, and with only the handler
# added it would report its missing script on every run. Strict, so fixing it
# makes these fail until the mark is removed.
OLD_LOG_DELETION = "call_cronjob_old_log_deletion.sh"
ALL_WRAPPER_PARAMS = [
    pytest.param(
        p,
        id=p.name,
        marks=pytest.mark.xfail(
            strict=True, reason="old-log deletion left off for now, see #258"
        ),
    )
    if p.name == OLD_LOG_DELETION
    else pytest.param(p, id=p.name)
    for p in ALL_WRAPPERS
]


@pytest.mark.parametrize("wrapper", ALL_WRAPPER_PARAMS)
def test_every_wrapper_reports_failures(wrapper):
    """A wrapper without the handler fails with nothing but a line in its log."""
    assert wrapper in WRAPPERS, (
        f"{wrapper.name} doesn't source cron_failure_handler.sh, so its failures go unreported"
    )


@pytest.mark.parametrize("wrapper", ALL_WRAPPER_PARAMS)
def test_wrapper_runs_a_script_that_exists(wrapper):
    """The wrappers cd to the repository root, then run a script or module from it.

    call_cronjob_old_log_deletion.sh ran cronjob_olg_log_deletion.py, which doesn't
    exist, so the job failed on every run.
    """
    text = wrapper.read_text()
    scripts = re.findall(r"^python (?!-m )(\S+)", text, flags=re.MULTILINE)
    modules = re.findall(r"^python -m (\S+)", text, flags=re.MULTILINE)
    assert scripts or modules, wrapper.name
    for script in scripts:
        assert (REPO / script).is_file(), (
            f"{wrapper.name} runs {script}, which doesn't exist"
        )
    for module in modules:
        path = REPO / module.replace(".", "/")
        assert path.with_suffix(".py").is_file() or (path / "__main__.py").is_file(), (
            f"{wrapper.name} runs module {module}, which doesn't exist"
        )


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
    match = re.search(r'CRON_FAILURE_DATAJOINT_PIN="([^"]+)"', HANDLER.read_text())
    assert match is not None, "CRON_FAILURE_DATAJOINT_PIN not found in the handler"
    pin = match.group(1)
    assert f'"{pin}"' in pyproject


@pytest.fixture
def notification(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "cron_failure_notification", HANDLER_DIR / "cron_failure_notification.py"
    )
    assert spec is not None and spec.loader is not None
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


# git pull --autostash keeps local edits on the prod checkout across pulls. When
# a stashed edit clashes with upstream, git leaves conflict markers and still
# exits 0 (#239), so cron_git_pull puts conflicted files back to the pulled
# version, keeps the edit in the stash and sends a warning.
PULLING_WRAPPERS = [
    p
    for p in WRAPPERS
    if "git pull" in p.read_text() or "cron_git_pull" in p.read_text()
]
GIT_ENV = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
    "GIT_CONFIG_GLOBAL": "/dev/null",
    "GIT_CONFIG_NOSYSTEM": "1",
}


def _git(cwd, *args, check=True):
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        env={"PATH": "/usr/bin:/bin", **GIT_ENV},
        check=check,
        capture_output=True,
        text=True,
    ).stdout


@pytest.fixture
def checkout(tmp_path):
    """A clone one commit behind its upstream, which changed line 1 of f.py."""
    if shutil.which("git") is None:
        pytest.skip("needs git")
    upstream = tmp_path / "upstream"
    upstream.mkdir()
    _git(upstream, "init", "-q", "-b", "master")
    (upstream / "f.py").write_text("l1\nl2\nl3\nl4\nl5\n")
    (upstream / "g.py").write_text("g\n")
    _git(upstream, "add", ".")
    _git(upstream, "commit", "-qm", "1")
    clone = tmp_path / "clone"
    _git(tmp_path, "clone", "-q", str(upstream), str(clone))
    (upstream / "f.py").write_text("UP\nl2\nl3\nl4\nl5\n")
    _git(upstream, "commit", "-qam", "2")
    return clone


def run_pull(checkout, prod, cmd="cron_git_pull; echo after-pull"):
    result = subprocess.run(
        ["bash", "-c", f'source "{HANDLER}"; cd "{checkout}"; {cmd}'],
        env={**prod.env, **GIT_ENV, "PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    calls = prod.log.read_text().splitlines() if prod.log.exists() else []
    return result, [c for c in calls if c.startswith("notify")]


def stash_count(checkout):
    return len(_git(checkout, "stash", "list").splitlines())


def test_git_pull_keeps_local_edits(checkout, prod):
    (checkout / "f.py").write_text("l1\nl2\nl3\nl4\nLOCAL\n")
    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert "after-pull" in result.stdout
    assert (checkout / "f.py").read_text() == "UP\nl2\nl3\nl4\nLOCAL\n"
    assert notify == []


def test_git_pull_restores_autostash_conflicts(checkout, prod):
    (checkout / "f.py").write_text("LOCAL\nl2\nl3\nl4\nl5\n")
    (checkout / "g.py").write_text("g local\n")
    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert "after-pull" in result.stdout
    assert (checkout / "f.py").read_text() == "UP\nl2\nl3\nl4\nl5\n"
    assert (checkout / "g.py").read_text() == "g local\n"
    assert stash_count(checkout) == 1
    assert _git(checkout, "status", "--porcelain").splitlines() == [" M g.py"]
    assert len(notify) == 1, notify
    assert "warning" in notify[0] and "f.py" in notify[0]


def test_git_pull_failure_is_a_warning(checkout, prod):
    _git(checkout, "remote", "set-url", "origin", str(checkout.parent / "missing"))
    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert "after-pull" in result.stdout
    assert len(notify) == 1, notify
    assert "warning" in notify[0]


def unmerged(checkout):
    return _git(checkout, "diff", "--name-only", "--diff-filter=U").split()


def drop_g_upstream(checkout, untrack=False):
    """Upstream deletes (or untracks) g.py, which prod edited."""
    upstream = checkout.parent / "upstream"
    _git(upstream, "rm", "-q", *(["--cached"] if untrack else []), "g.py")
    _git(upstream, "commit", "-qm", "drop g.py")
    (checkout / "g.py").write_text("g local\n")
    return upstream


def commit_conflicting_on_prod(checkout, rebase="false"):
    """Prod commits a change to f.py that conflicts with upstream's."""
    _git(checkout, "config", "pull.rebase", rebase)
    (checkout / "f.py").write_text("PROD\nl2\nl3\nl4\nl5\n")
    _git(checkout, "commit", "-qam", "prod commit")


# #243: upstream deletes or untracks a file that prod edited. The autostash then
# gives a modify/delete conflict; `git checkout HEAD -- g.py` failed because
# g.py is not in HEAD, the index stayed unmerged and every later pull failed.
@pytest.mark.parametrize("untrack", [False, True], ids=["deleted", "untracked"])
def test_git_pull_restores_modify_delete_conflicts(checkout, prod, untrack):
    upstream = drop_g_upstream(checkout, untrack)

    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert "after-pull" in result.stdout
    assert unmerged(checkout) == []
    assert (checkout / "f.py").read_text() == "UP\nl2\nl3\nl4\nl5\n"
    # The checkout matches upstream; the edit stays in the stash.
    assert not (checkout / "g.py").exists()
    assert _git(checkout, "status", "--porcelain") == ""
    assert stash_count(checkout) == 1
    assert "g local" in _git(checkout, "stash", "show", "-p", "--include-untracked")
    assert len(notify) == 1, notify
    assert "warning" in notify[0] and "g.py" in notify[0]

    # The next pull works again, also when upstream adds the file back.
    (upstream / "g.py").write_text("g back\n")
    (upstream / "h.py").write_text("h\n")
    _git(upstream, "add", "g.py", "h.py")
    _git(upstream, "commit", "-qm", "3")
    prod.log.unlink(missing_ok=True)
    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert (checkout / "h.py").exists()
    assert (checkout / "g.py").read_text() == "g back\n"
    assert notify == []


@pytest.mark.parametrize("rebase", ["false", "true"], ids=["merge", "rebase"])
def test_git_pull_with_diverging_local_commits_changes_nothing(checkout, prod, rebase):
    # Prod has a local commit that conflicts with upstream. The pull must not
    # stop halfway through a merge or rebase and leave conflict markers.
    commit_conflicting_on_prod(checkout, rebase)

    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert "after-pull" in result.stdout
    assert (checkout / "f.py").read_text() == "PROD\nl2\nl3\nl4\nl5\n"
    assert _git(checkout, "status", "--porcelain") == ""
    assert _git(checkout, "log", "-1", "--format=%s").strip() == "prod commit"
    assert len(notify) == 1, notify
    assert "warning" in notify[0]


def test_git_pull_leaves_a_merge_in_progress_alone(checkout, prod):
    # Someone is resolving a merge by hand in the checkout: don't touch it.
    commit_conflicting_on_prod(checkout)
    _git(checkout, "fetch", "-q")
    _git(checkout, "merge", "origin/master", check=False)
    assert unmerged(checkout) == ["f.py"]

    result, notify = run_pull(checkout, prod)
    assert result.returncode == 0, result.stderr
    assert "after-pull" in result.stdout
    assert unmerged(checkout) == ["f.py"]
    assert _git(checkout, "rev-parse", "-q", "--verify", "MERGE_HEAD").strip()
    assert len(notify) == 1, notify
    assert "warning" in notify[0]


# Several wrappers pull the same prod checkout. Two fetches at once failed with
# "error: fetching ref refs/remotes/origin/master failed: incorrect old value
# provided", so cron_git_pull takes turns through a lock on the checkout.

needs_flock = pytest.mark.skipif(shutil.which("flock") is None, reason="needs flock")


def start_pull(checkout, prod, **env):
    return subprocess.Popen(
        [
            "bash",
            "-c",
            f'source "{HANDLER}"; cd "{checkout}"; cron_git_pull; echo after-pull',
        ],
        env={**prod.env, **GIT_ENV, "PATH": "/usr/bin:/bin", **env},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def hold_lock(checkout):
    """Another pull in progress: hold the checkout's lock until killed."""
    # Its own process group: the sleep inherits the lock, so release kills both
    holder = subprocess.Popen(
        ["flock", str(checkout), "sleep", "60"], start_new_session=True
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        probe = subprocess.run(["flock", "-n", str(checkout), "true"], check=False)
        if probe.returncode != 0:
            return holder
        time.sleep(0.05)
    release(holder)
    pytest.fail("could not take the lock")


def release(holder):
    os.killpg(holder.pid, signal.SIGKILL)
    holder.wait()


def notifications(prod):
    calls = prod.log.read_text().splitlines() if prod.log.exists() else []
    return [c for c in calls if c.startswith("notify")]


@needs_flock
def test_git_pull_waits_for_another_pull(checkout, prod):
    holder = hold_lock(checkout)
    try:
        pull = start_pull(checkout, prod)
        time.sleep(2)
        assert pull.poll() is None, "pulled while another pull held the lock"
        assert (checkout / "f.py").read_text().startswith("l1")
    finally:
        release(holder)
    out, err = pull.communicate(timeout=60)
    assert pull.returncode == 0, err
    assert "after-pull" in out
    assert (checkout / "f.py").read_text().startswith("UP")
    assert notifications(prod) == []


@needs_flock
def test_git_pull_gives_up_waiting_with_a_warning(checkout, prod):
    holder = hold_lock(checkout)
    try:
        pull = start_pull(checkout, prod, CRON_GIT_PULL_LOCK_TIMEOUT="1")
        out, err = pull.communicate(timeout=30)
    finally:
        release(holder)
    assert pull.returncode == 0, err
    assert "after-pull" in out
    assert (checkout / "f.py").read_text().startswith("l1")
    notify = notifications(prod)
    assert len(notify) == 1, notify
    assert "warning" in notify[0] and "lock" in notify[0]


@needs_flock
def test_simultaneous_pulls_all_succeed(checkout, prod):
    pulls = [start_pull(checkout, prod) for _ in range(4)]
    results = [p.communicate(timeout=60) for p in pulls]
    for p, (out, err) in zip(pulls, results, strict=True):
        assert p.returncode == 0, err
        assert "after-pull" in out
    assert (checkout / "f.py").read_text().startswith("UP")
    assert notifications(prod) == []


@pytest.mark.parametrize("wrapper", PULLING_WRAPPERS, ids=lambda p: p.name)
def test_wrapper_runs_job_when_pull_fails(wrapper, prod):
    _stub(
        prod.bin / "git",
        'echo "git $*" >> "$STUB_LOG"; [ "$1" = pull ] && exit 1; exit 0',
    )
    result, calls = run_wrapper(wrapper, prod)
    assert result.returncode == 0, result.stderr
    assert any(c.startswith("python ") for c in calls), calls
    notify = [c for c in calls if c.startswith("notify")]
    assert len(notify) == 1 and "warning" in notify[0], calls


def test_pulling_wrappers_found():
    assert len(PULLING_WRAPPERS) == 5


def test_warning_message(notification, monkeypatch):
    sent = []

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setenv("DEV_NOTIFICATIONS_WEBHOOK", "https://hooks.example/x")
    monkeypatch.setattr(
        notification, "urlopen", lambda req, timeout: sent.append(req) or Response()
    )
    notification.main("call_x.sh", "warning", "git pull in /repo")
    text = json.loads(sent[0].data)["text"]
    assert text.startswith(":warning:")
    assert "failed" not in text
    assert "git pull in /repo" in text

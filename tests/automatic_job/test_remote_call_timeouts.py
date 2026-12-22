"""Remote calls (ssh, scp, globus, sbatch) must give up instead of hanging.

A dropped connection or a stuck cluster filesystem can leave ssh, scp or a
globus command running forever. The automatic job runs under ``flock -n``
(``crontab_example:1``), so one hung call would block every later run, and the
cron failure handler would never hear about it.

Each test swaps the command for a child that sleeps for a minute, shortens the
module's timeouts to a second and checks the call gives up with its usual failure.
"""

import ast
import importlib
import itertools
from pathlib import Path
import subprocess
import sys
import threading
import types

import pytest

REPO = Path(__file__).resolve().parents[2]
AUTOMATIC_JOB = REPO / "u19_pipeline" / "automatic_job"
FT = "u19_pipeline.automatic_job.clusters_paths_and_transfers"
SC = "u19_pipeline.automatic_job.slurm_creator"
SYSTEM_PROCESS = {"COMPLETED": 1, "SUCCESS": 0, "ERROR": -1}


# Static check: also covers pupillometry_handler, which needs a database to import

REMOTE_MODULES = [
    "clusters_paths_and_transfers.py",
    "slurm_creator.py",
    "pupillometry_handler.py",
]


def _is_method_call(stmt, method):
    return (
        isinstance(stmt, ast.Expr)
        and isinstance(stmt.value, ast.Call)
        and isinstance(stmt.value.func, ast.Attribute)
        and stmt.value.func.attr == method
    )


def _calls_without_timeout(path):
    tree = ast.parse(path.read_text(), filename=str(path))
    # p.kill() then p.communicate() collects a killed child (the pattern in the
    # subprocess docs); it can't block, so it needs no timeout
    after_kill = set()
    for node in ast.walk(tree):
        for field in ("body", "orelse", "finalbody", "handlers"):
            stmts = getattr(node, field, None)
            if not isinstance(stmts, list):
                continue
            for prev, stmt in itertools.pairwise(stmts):
                if _is_method_call(prev, "kill") and _is_method_call(
                    stmt, "communicate"
                ):
                    after_kill.add(stmt.lineno)
    missing = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        if node.lineno in after_kill:
            continue
        name = node.func.attr
        on_subprocess = (
            isinstance(node.func.value, ast.Name) and node.func.value.id == "subprocess"
        )
        runs_a_command = (
            on_subprocess and name in ("run", "check_output", "check_call", "call")
        ) or name == "communicate"
        if runs_a_command and not any(k.arg == "timeout" for k in node.keywords):
            missing.append(f"{path.name}:{node.lineno} {name}()")
    return missing


@pytest.mark.parametrize("name", REMOTE_MODULES)
def test_every_subprocess_call_has_a_timeout(name):
    assert _calls_without_timeout(AUTOMATIC_JOB / name) == []


def _is_ssh_options(elt):
    """*ssh_options or *ft.ssh_options"""
    if not isinstance(elt, ast.Starred):
        return False
    value = elt.value
    return (isinstance(value, ast.Name) and value.id == "ssh_options") or (
        isinstance(value, ast.Attribute) and value.attr == "ssh_options"
    )


def _ssh_commands_without_options(path):
    """ssh command lists that leave out ssh_options (BatchMode, timeouts)"""
    tree = ast.parse(path.read_text(), filename=str(path))
    missing = []
    for node in ast.walk(tree):
        if not (
            isinstance(node, ast.List)
            and node.elts
            and isinstance(node.elts[0], ast.Constant)
            and node.elts[0].value in ("ssh", "scp")
        ):
            continue
        if not any(map(_is_ssh_options, node.elts)):
            missing.append(f"{path.name}:{node.lineno}")
    return missing


@pytest.mark.parametrize("name", REMOTE_MODULES)
def test_every_ssh_call_uses_the_shared_options(name):
    # Without BatchMode=yes a refused key falls back to password prompts, each one a
    # failed login for u19prod on spock
    assert _ssh_commands_without_options(AUTOMATIC_JOB / name) == []


# Behaviour: the calls give up


@pytest.fixture
def modules(monkeypatch):
    pytest.importorskip("element_interface")  # comes from the "pipeline" extra
    dj = pytest.importorskip("datajoint")
    custom = dict(dj.config.get("custom") or {}, root_data_dir="/tmp/root")
    custom.pop("spock_ephys_env", None)
    monkeypatch.setitem(dj.config, "custom", custom)
    params_config = types.ModuleType("params_config")
    vars(params_config).update(system_process=SYSTEM_PROCESS)
    monkeypatch.setitem(
        sys.modules, "u19_pipeline.automatic_job.params_config", params_config
    )
    for name in (FT, SC):
        monkeypatch.delitem(sys.modules, name, raising=False)
    ft = importlib.import_module(FT)
    sc = importlib.import_module(SC)
    monkeypatch.setattr(sc, "is_this_spock", lambda: False)
    for attr in ("remote_timeout_s", "remote_long_timeout_s"):
        monkeypatch.setattr(ft, attr, 1, raising=False)
    yield types.SimpleNamespace(ft=ft, sc=sc)
    for name in (FT, SC):
        sys.modules.pop(name, None)


@pytest.fixture
def hung(monkeypatch):
    """Every command started becomes a child that sleeps for a minute."""
    commands, started = [], []
    real_popen = subprocess.Popen

    class HungPopen(real_popen):
        def __init__(self, args, *a, **kwargs):
            commands.append(args)
            kwargs.pop("shell", None)
            super().__init__(
                [sys.executable, "-c", "import time; time.sleep(60)"], *a, **kwargs
            )
            started.append(self)

    monkeypatch.setattr(subprocess, "Popen", HungPopen)
    yield types.SimpleNamespace(commands=commands, started=started)
    for p in started:
        if p.poll() is None:
            p.kill()
            p.wait()


def call_or_fail(hung, func, *args):
    """Run func in a thread; fail if it's still running after 20 s."""
    outcome = {}

    def target():
        try:
            outcome["value"] = func(*args)
        except BaseException as e:  # reported to the test below
            outcome["error"] = e

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout=20)
    if thread.is_alive():
        for p in hung.started:
            p.kill()
        thread.join(timeout=5)
        pytest.fail(f"{func.__name__} hung on {hung.commands[-1]!r}")
    return outcome


def assert_ssh_batch_mode(command):
    assert command[0] in ("ssh", "scp"), command
    assert "BatchMode=yes" in command, (
        f"{command[0]} could stop at a password prompt: {command}"
    )


def test_scp(modules, hung):
    outcome = call_or_fail(hung, modules.ft.run_scp, "/tmp/a", "host:/tmp/b")
    returncode, message = outcome["value"]
    assert returncode != 0
    assert "1 s" in message
    assert_ssh_batch_mode(hung.commands[0])


def test_globus_transfer(modules, hung):
    outcome = call_or_fail(
        hung, modules.ft.request_globus_transfer, "job", "src", "dst", "/a", "/b"
    )
    assert outcome["value"]["status"] == SYSTEM_PROCESS["ERROR"]
    assert "1 s" in outcome["value"]["error_info"]


def test_globus_transfer_status_is_checked_again(modules, hung):
    """No answer isn't a failed transfer: report it still running, ask again next run."""
    outcome = call_or_fail(hung, modules.ft.request_globus_transfer_status, "123")
    assert outcome["value"]["status"] == SYSTEM_PROCESS["SUCCESS"]


def test_check_directory_exists(modules, hung):
    outcome = call_or_fail(
        hung,
        modules.ft.check_directory_exists_cluster,
        "d",
        "spock",
        "electrophysiology",
    )
    assert isinstance(outcome.get("error"), subprocess.TimeoutExpired)
    assert_ssh_batch_mode(hung.commands[0])


def test_delete_directory(modules, hung):
    outcome = call_or_fail(
        hung, modules.ft.delete_directory_cluster, "/proc/d", "spock"
    )
    assert outcome["value"] == -1
    assert_ssh_batch_mode(hung.commands[0])


def test_globus_delete(modules, hung):
    outcome = call_or_fail(hung, modules.ft.delete_directory_tiger_globus, "ephys", "d")
    assert outcome["value"] != 0


def test_delete_empty_directories(modules, hung):
    outcome = call_or_fail(
        hung, modules.ft.delete_empty_data_directory_cluster, "spock"
    )
    assert "error" not in outcome, outcome
    assert_ssh_batch_mode(hung.commands[0])


def test_sbatch(modules, hung):
    params = {
        "recording_modality": "electrophysiology",
        "process_repository": "BrainCogsEphysSorters",
        "process_cluster": "spock",
        "process_script": "main_script.py",
    }
    outcome = call_or_fail(
        hung,
        modules.sc.queue_slurm_file,
        7,
        params,
        "raw",
        "proc",
        "electrophysiology",
        "/s",
    )
    status, job_id, message = outcome["value"]
    assert status == SYSTEM_PROCESS["ERROR"]
    assert job_id == -1
    assert "1 s" in message


@pytest.mark.parametrize("exists", [True, False])
def test_check_directory_command_runs_in_the_remote_shell(
    modules, monkeypatch, tmp_path, exists
):
    """The remote command is parsed by a shell on the cluster: run it in a local bash."""
    root = tmp_path / "raw data"
    if exists:
        (root / "electrophysiology" / "my dir").mkdir(parents=True)
    spock = dict(modules.ft.cluster_vars["spock"], root_data_dir=str(root))
    monkeypatch.setitem(modules.ft.cluster_vars, "spock", spock)
    seen = []
    real_check_output = subprocess.check_output

    def check_output(command, timeout):
        seen.append(command)
        return real_check_output(["bash", "-c", command[-1]], timeout=timeout)

    monkeypatch.setattr(modules.ft.subprocess, "check_output", check_output)
    result = modules.ft.check_directory_exists_cluster(
        "my dir", "spock", "electrophysiology"
    )
    expected = (root / "electrophysiology" / "my dir").as_posix() if exists else "0"
    assert result == expected
    assert seen[0][:-1] == [
        "ssh",
        *modules.ft.ssh_options,
        "u19prod@" + spock["hostname"],
    ]

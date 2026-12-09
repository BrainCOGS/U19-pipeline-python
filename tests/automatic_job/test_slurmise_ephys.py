import json
import sys
import types

from u19_pipeline.automatic_job.slurmise_ephys import shadow_prediction


def test_shadow_prediction_logs_size_without_changing_submission(
    tmp_path, monkeypatch, capsys
):
    folder = tmp_path / "electrophysiology" / "probe"
    folder.mkdir(parents=True)
    (folder / "recording.ap.bin").write_bytes(b"1234")
    api = types.ModuleType("slurmise.api")
    job_data = types.ModuleType("slurmise.job_data")

    class JobData:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class Slurmise:
        def __init__(self, config):
            assert config == "example.toml"

        def raw_predict(self, job):
            assert job.numerics["size_gib"] == 4 / 1024**3
            return types.SimpleNamespace(memory=1000, runtime=20), []

    api.Slurmise = Slurmise
    job_data.JobData = JobData
    monkeypatch.setitem(sys.modules, "slurmise", types.ModuleType("slurmise"))
    monkeypatch.setitem(sys.modules, "slurmise.api", api)
    monkeypatch.setitem(sys.modules, "slurmise.job_data", job_data)
    shadow_prediction(42, "probe", tmp_path, "example.toml")
    result = json.loads(capsys.readouterr().out.removeprefix("slurmise_ephys "))
    assert result["job_id"] == 42
    assert result["memory_mb"] == 1000


def test_missing_input_does_not_raise(tmp_path, capsys):
    shadow_prediction(42, "missing", tmp_path, "example.toml")
    assert "prediction unavailable" in capsys.readouterr().out


def test_disabled_does_nothing(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("U19_SLURMISE_TOML", raising=False)
    shadow_prediction(42, "missing", tmp_path)
    assert not capsys.readouterr().out

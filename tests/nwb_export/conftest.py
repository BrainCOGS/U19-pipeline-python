"""The throwaway database of the NWB queue tests."""

import datajoint as dj
import dbskip
import pytest

USER = "nwb_db_test"


@pytest.fixture
def nwb():
    """``nwb_production`` on a throwaway database; never a lab database."""
    host = dj.config["database.host"]
    prefix = dj.config["custom"]["database.prefix"]
    if host not in ("127.0.0.1", "localhost") or not prefix.startswith("u19_test_"):
        message = f"these tests write rows; {prefix!r} on {host!r} is not throwaway"
        if dbskip.run_db:
            pytest.fail(message, pytrace=False)
        pytest.skip(message)
    from u19_pipeline import nwb_production

    def clean():
        jobs = nwb_production.NwbExportJob & {"user_id": USER}
        for table in (
            nwb_production.NwbExportModality,
            nwb_production.NwbExportJobDandi,
            nwb_production.NwbExportLogStatus,
            nwb_production.NwbExportValidation,
        ):
            (table & jobs.proj()).delete_quick()
        jobs.delete_quick()
        for table in (
            nwb_production.DandiCredentials,
            nwb_production.DandiRegisteredDandiset,
        ):
            (table & {"user_id": USER}).delete_quick()

    clean()
    yield nwb_production
    clean()

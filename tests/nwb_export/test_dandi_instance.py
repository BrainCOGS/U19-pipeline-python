"""The dandi_instance feature flag picks one DANDI server per database."""

import pytest

from u19_pipeline.nwb_export.dandi.instance import SERVERS, server_for


@pytest.mark.parametrize("value", [None, "", "sandbox", " Sandbox "])
def test_unset_or_sandbox_means_sandbox(value):
    server = server_for(value)
    assert server.sandbox
    assert server.api_url == "https://api.sandbox.dandiarchive.org/api"


def test_production():
    server = server_for("production")
    assert not server.sandbox
    assert server.dandiset_url("000123") == "https://dandiarchive.org/dandiset/000123"


def test_unknown_value_is_rejected():
    with pytest.raises(ValueError, match="dandi_instance"):
        server_for("staging")


def test_servers_have_distinct_archives():
    assert len({server.api_url for server in SERVERS.values()}) == len(SERVERS)

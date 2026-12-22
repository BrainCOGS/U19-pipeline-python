"""The two DANDI servers, and no default between them."""

import pytest

from u19_pipeline.nwb_export.dandi.instance import SERVERS, server_for


def test_servers_are_separate_archives():
    assert not server_for("production").sandbox
    assert server_for("sandbox").sandbox
    assert len({server.api_url for server in SERVERS.values()}) == len(SERVERS)
    url = "https://dandiarchive.org/dandiset/000123"
    assert server_for("production").dandiset_url("000123") == url


@pytest.mark.parametrize("name", [None, "", "unknown", "staging", "Production"])
def test_a_missing_or_unknown_server_is_refused(name):
    """Nothing stands in for a server that was not recorded."""
    with pytest.raises(ValueError, match="production"):
        server_for(name)

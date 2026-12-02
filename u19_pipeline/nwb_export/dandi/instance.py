"""Which DANDI server NWB exports upload to.

Production and the sandbox are separate archives with separate logins, API keys
and dandiset IDs. The sandbox is for developers testing the pipeline, so users
never choose: the ``dandi_instance`` row in ``lab.FeatureFlag`` picks the server
for the whole database, and the website and the worker read the same row.

A missing row means the sandbox, so a database that has not been configured
cannot upload to the public archive by accident. Set ``flag_value`` to
``production`` on the production database once uploads should go live.
"""

from __future__ import annotations

from dataclasses import dataclass

FLAG_NAME = "dandi_instance"


@dataclass(frozen=True)
class DandiServer:
    name: str
    label: str
    web_url: str
    api_url: str

    @property
    def sandbox(self) -> bool:
        return self.name == "sandbox"

    def dandiset_url(self, dandiset_id: str) -> str:
        return f"{self.web_url}/dandiset/{dandiset_id}"


SERVERS = {
    "production": DandiServer(
        "production",
        "DANDI Archive",
        "https://dandiarchive.org",
        "https://api.dandiarchive.org/api",
    ),
    "sandbox": DandiServer(
        "sandbox",
        "DANDI sandbox (developer testing)",
        "https://sandbox.dandiarchive.org",
        "https://api.sandbox.dandiarchive.org/api",
    ),
}
DEFAULT_SERVER = "sandbox"


def server_for(flag_value: str | None) -> DandiServer:
    """The server named by the ``dandi_instance`` flag; the sandbox when unset."""
    name = (flag_value or DEFAULT_SERVER).strip().lower()
    if name not in SERVERS:
        raise ValueError(
            f"lab.FeatureFlag {FLAG_NAME!r} must be one of {sorted(SERVERS)}, not {flag_value!r}."
        )
    return SERVERS[name]

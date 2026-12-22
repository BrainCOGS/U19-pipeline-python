"""The DANDI servers NWB exports can be uploaded to.

The public archive and the sandbox are separate archives with separate logins, API
keys and dandiset IDs. The website user picks the server for each key, dandiset and
upload, and the database records it. Nothing here has a default: an upload without a
recorded server is refused.
"""

from __future__ import annotations

from dataclasses import dataclass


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
        "DANDI (public archive)",
        "https://dandiarchive.org",
        "https://api.dandiarchive.org/api",
    ),
    "sandbox": DandiServer(
        "sandbox",
        "DANDI sandbox (testing)",
        "https://sandbox.dandiarchive.org",
        "https://api.sandbox.dandiarchive.org/api",
    ),
}


def server_for(name: str | None) -> DandiServer:
    """The server recorded as *name*. Raises ValueError when it is missing or unknown."""
    if name not in SERVERS:
        raise ValueError(
            f"The DANDI server must be one of {sorted(SERVERS)}, not {name!r}."
        )
    return SERVERS[name]

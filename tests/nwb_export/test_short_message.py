"""The page shows the reason and the remedy of a failure."""

import pytest

pytestmark = pytest.mark.no_db


def test_a_long_message_keeps_its_file_and_its_remedy():
    from u19_pipeline.automatic_job.nwb_export_handler import short_message

    path = (
        "/mnt/cup/braininit/Data/Raw/electrophysiology/" + "folder/" * 12 + "x.nidq.bin"
    )
    text = short_message(ValueError(f"{path}: {'detail ' * 80}name the channels"))
    assert len(text) <= 512
    assert text.startswith("Raw/electrophysiology/folder/")
    assert text.endswith("name the channels")
    assert short_message(ValueError("short")) == "short"

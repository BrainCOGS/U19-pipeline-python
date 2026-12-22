import logging
from unittest.mock import Mock, call

import pytest


def test_daily_behavior_sync_skips_permanent_failures_only(caplog):
    from u19_alignment.ephys.pulses import PermanentBehaviorSyncError

    from u19_pipeline.automatic_job.populate_missing_syncbehavior_ephys import (
        populate_missing,
    )

    populate = Mock(
        side_effect=[
            PermanentBehaviorSyncError("no sync file"),
            RuntimeError("database unavailable"),
            None,
        ]
    )
    keys = [{"recording_id": i} for i in range(1, 4)]

    with pytest.raises(RuntimeError, match="Failed to populate 1 behavior"):
        populate_missing(keys, populate)

    assert populate.call_args_list == [call(key) for key in keys]
    assert "Skipping" in caplog.text
    assert "no sync file" in caplog.text
    assert "database unavailable" in caplog.text

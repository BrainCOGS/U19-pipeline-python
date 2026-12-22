"""Retry pending ephys behavior sync for recent recordings."""

import datetime
import logging
import time

import pandas as pd
from u19_alignment.ephys.pulses import PermanentBehaviorSyncError

logger = logging.getLogger(__name__)


def populate_missing(keys, populate):
    failures = 0
    for key in keys:
        try:
            populate(key)
        except PermanentBehaviorSyncError as error:
            logger.warning("Skipping BehaviorSync for %s: %s", key, error)
        except Exception:
            failures += 1
            logger.exception("BehaviorSync failed for %s", key)

    if failures:
        raise RuntimeError(f"Failed to populate {failures} behavior sync recordings")


def main():
    from scripts.conf_file_finding import try_find_conf_file

    try_find_conf_file()
    time.sleep(1)

    from u19_pipeline import ephys_pipeline as ep, recording

    past_date = datetime.date.today() - datetime.timedelta(days=30)
    query_session_date = 'session_date >="' + past_date.strftime("%Y-%m-%d") + '"'

    all_recs = (
        (recording.Recording & "recording_modality='electrophysiology'")
        * (recording.Recording.BehaviorSession & query_session_date)
    ).join(ep.BehaviorSync, left=True)
    all_recs = pd.DataFrame(
        all_recs.fetch(
            "recording_id",
            "subject_fullname",
            "session_date",
            "session_number",
            as_dict=True,
        )
    )

    not_sync_recs = pd.DataFrame(
        (recording.Recording * ep.BehaviorSync).fetch("KEY", as_dict=True)
    )

    not_sync_recs2 = pd.merge(all_recs, not_sync_recs, how="left", indicator=True)
    not_sync_recs2 = not_sync_recs2.loc[not_sync_recs2["_merge"] == "left_only", :]
    not_sync_recs2 = not_sync_recs2.sort_values(by="session_date", ascending=False)
    not_sync_recs2 = not_sync_recs2.reset_index(drop=True)

    keys = (
        {"recording_id": recording_id}
        for recording_id in not_sync_recs2["recording_id"]
    )
    populate_missing(keys, ep.BehaviorSync.populate)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()

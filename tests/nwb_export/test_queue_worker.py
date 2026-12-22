"""Queue-pass reservation recovery and registered-session snapshot checks."""

import json
from datetime import date
from unittest.mock import MagicMock

import numpy as np
import pytest

from u19_pipeline.nwb_export import reservation
from u19_pipeline.nwb_export.source_request import session_matches

KEY = {
    "subject_fullname": "tester_X",
    "session_date": date(2026, 11, 4),
    "session_number": 2,
}


def _stored(session: dict) -> dict:
    # The scheduler stores the request through json.dumps(..., default=str).
    return json.loads(json.dumps(session, default=str))


@pytest.mark.parametrize("number", [2, np.int64(2)])
def test_session_matches_after_json(number):
    assert session_matches(_stored({**KEY, "session_number": number}), KEY)


@pytest.mark.parametrize("snapshot", [None, _stored({**KEY, "session_number": 3}), {}])
def test_session_mismatch(snapshot):
    assert not session_matches(snapshot, KEY)


class FakeJobs:
    """The parts of a DataJoint JobTable the queue pass uses."""

    def __init__(self, row=None, user="worker@%", live=False):
        self.row = row
        self.connection = MagicMock()
        self.connection.get_user.return_value = user
        self.connection.query.return_value.fetchone.return_value = (
            (1,) if live else None
        )

    def reserve(self, table_name, key):
        if self.row is not None:
            return False
        self.row = {"user": "worker@%", "host": "this", "pid": 2, "connection_id": 8}
        return True

    def __and__(self, restriction):
        jobs = self

        class Restricted:
            def fetch(self, *attrs, as_dict):
                return [] if jobs.row is None else [jobs.row]

            def __and__(self, _):
                return self

            def delete_quick(self):
                jobs.row = None

        return Restricted()


def _row(**extra):
    return {
        "user": "worker@%",
        "host": "other-host",
        "pid": 1,
        "connection_id": 7,
        **extra,
    }


def test_free_queue_is_reserved():
    jobs = FakeJobs()
    assert reservation.reserve_queue_pass(jobs, "nwb_export_job", {})
    jobs.connection.query.assert_not_called()


def test_dead_reservation_is_replaced():
    jobs = FakeJobs(row=_row())
    assert reservation.reserve_queue_pass(jobs, "nwb_export_job", {})
    assert jobs.row is not None
    assert jobs.row["connection_id"] == 8


def test_live_connection_keeps_the_reservation():
    jobs = FakeJobs(row=_row(), live=True)
    assert not reservation.reserve_queue_pass(jobs, "nwb_export_job", {})
    assert jobs.row is not None
    assert jobs.row["connection_id"] == 7


def test_running_local_worker_keeps_the_reservation(monkeypatch):
    monkeypatch.setattr(reservation.platform, "node", lambda: "other-host")
    monkeypatch.setattr(reservation, "_pid_running", lambda pid: True)
    jobs = FakeJobs(row=_row())
    assert not reservation.reserve_queue_pass(jobs, "nwb_export_job", {})


def test_another_accounts_reservation_is_left_alone():
    jobs = FakeJobs(row=_row(user="someone@%"))
    assert not reservation.reserve_queue_pass(jobs, "nwb_export_job", {})
    jobs.connection.query.assert_not_called()

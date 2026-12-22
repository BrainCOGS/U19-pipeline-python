"""End-to-end tests of main_live_monitor_alert against a fake DataJoint.

FakeRelation mimics just enough of DataJoint 0.14 for the queries the live
monitor makes: dict and list-of-dict restrictions (keys missing from the
table are ignored, as in DataJoint), proj, joins, aggr and fetch. A string
restriction with unbalanced quotes raises, as MySQL would.
"""

import datetime as dt
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from u19_pipeline.alert_system.live_monitor_alert import live_monitor_alert as lma

KEY = ["subject_fullname", "session_date", "session_number"]


def _matches(df, restriction):
    if isinstance(restriction, str):
        if restriction.count("'") % 2:
            raise RuntimeError(f"SQL syntax error near {restriction!r}")
        return pd.Series(True, index=df.index)  # time windows: not modelled
    if isinstance(restriction, dict):
        restriction = [restriction]
    mask = pd.Series(False, index=df.index)
    for cond in restriction:
        row_mask = pd.Series(True, index=df.index)
        for col, val in cond.items():
            if col in df.columns:
                row_mask &= df[col].astype(str) == str(val)
        mask |= row_mask
    return mask


class FakeRelation:
    def __init__(self, db, name, restrictions=()):
        self.db, self.name, self.restrictions = db, name, tuple(restrictions)

    def __and__(self, restriction):
        return FakeRelation(self.db, self.name, (*self.restrictions, restriction))

    def __mul__(self, other):
        return FakeRelation(
            self.db, f"{self.name}*{other.name}", self.restrictions + other.restrictions
        )

    def proj(self, *args, **kwargs):
        return self

    def aggr(self, other, **kwargs):
        return FakeRelation(
            self.db, f"aggr({self.name},{other.name})", other.restrictions
        )

    def fetch(self, *args, **kwargs):
        df = self.db.table(self.name)
        for restriction in self.restrictions:
            self.db.restrictions.append((self.name, restriction))
            df = df.loc[_matches(df, restriction)]
        if self.name == "aggr(SessionStarted,LiveSessionStats)":
            df = df.groupby(KEY, as_index=False)["current_datetime"].max()
        return df.to_dict("records")

    def insert1(self, row):
        self.db.inserted.append((self.name, dict(row)))


class FakeDB:
    def __init__(self, started, live, counts, users, subjects):
        self.started, self.live = pd.DataFrame(started), pd.DataFrame(live)
        self.counts, self.users = pd.DataFrame(counts), pd.DataFrame(users)
        self.subjects = pd.DataFrame(subjects)
        self.restrictions, self.inserted = [], []

    def table(self, name):
        if name.endswith("Subject*SessionStarted"):
            sessions = self.started.merge(self.subjects, on="subject_fullname")
            if name.startswith("User*"):  # master's inner join, kept for comparison
                return self.users.merge(sessions, on="user_id")
            return sessions
        return {
            "aggr(SessionStarted,LiveSessionStats)": self.live,  # grouped in fetch
            "SessionStarted": self.started,
            "ReportedLiveSessionStats": pd.DataFrame(columns=KEY),
            "aggr(Subject,Session)": self.counts,
            "LiveSessionStats": self.live,
            "User": self.users,
        }[name]

    def modules(self):
        def rel(name):
            return FakeRelation(self, name)

        return {
            "acquisition": SimpleNamespace(
                SessionStarted=rel("SessionStarted"),
                ReportedLiveSessionStats=rel("ReportedLiveSessionStats"),
                Session=rel("Session"),
                LiveSessionStats=rel("LiveSessionStats"),
            ),
            "lab": SimpleNamespace(User=rel("User")),
            "subject": SimpleNamespace(Subject=rel("Subject")),
        }


NOW = dt.datetime.now(tz=ZoneInfo("America/New_York")).replace(tzinfo=None)
TODAY = dt.datetime.now().astimezone().date()  # local, like the module


def _ago(minutes):
    return NOW - dt.timedelta(minutes=minutes)


def _session(subject, rig, started_min_ago):
    return {
        "subject_fullname": subject,
        "session_date": TODAY,
        "session_number": 1,
        "is_finished": 0,
        "session_location": rig,
        "session_start_time": _ago(started_min_ago),
    }


def _trial(subject, minutes_ago, violation, trial_idx=10):
    return {
        "subject_fullname": subject,
        "session_date": TODAY,
        "session_number": 1,
        "current_datetime": _ago(minutes_ago).replace(microsecond=0),
        "violation_trial": violation,
        "block": 1,
        "trial_idx": trial_idx,
        "total_trials": trial_idx,
    }


@pytest.fixture
def run(monkeypatch):
    sent = []
    monkeypatch.setattr(lma.dj, "conn", lambda: None)
    monkeypatch.setattr(lma.su, "get_webhook_list", lambda conf, lab: ["hook"])
    monkeypatch.setattr(
        lma.su, "send_slack_notification", lambda hook, msg: sent.append(msg)
    )
    monkeypatch.setattr(lma.time, "sleep", lambda s: None)

    def _run(db):
        mods = db.modules()
        monkeypatch.setattr(
            lma.dj, "create_virtual_module", lambda name, schema: mods[name]
        )
        lma.main_live_monitor_alert()
        return sent

    return _run


def _block(msg, i):
    lines = msg["blocks"][i]["text"]["text"].splitlines()[1:]
    return dict(line.strip("*").split("* : ") for line in lines if "* : " in line)


def _alerts(sent):
    """(session info, minutes in title) per Slack message."""
    title = [msg["blocks"][0]["text"]["text"] for msg in sent]
    minutes = [int(t.split("More than ")[1].split()[0]) for t in title]
    return [(_block(msg, 2), m) for msg, m in zip(sent, minutes, strict=True)]


def _reported(db):
    return [row["subject_fullname"] for _, row in db.inserted]


U1 = [{"user_id": "u1", "slack": "U1"}]


def _db(sessions, live, users=U1, owners=None, counts=None):
    """FakeDB whose subjects all have 5 past sessions and belong to u1,
    unless owners ({subject: user_id}) or counts say otherwise."""
    subjects = [s["subject_fullname"] for s in sessions]
    owners = owners or dict.fromkeys(subjects, "u1")
    if counts is None:
        counts = [{"subject_fullname": s, "num_sessions": 5} for s in subjects]
    return FakeDB(
        started=sessions,
        live=live,
        counts=counts,
        users=pd.DataFrame(users, columns=["user_id", "slack"]),
        subjects=[{"subject_fullname": s, "user_id": u} for s, u in owners.items()],
    )


def test_no_recent_sessions(run):
    assert run(_db([], [])) == []


def test_only_violation_trials_alerts(run):
    """A stuck rig logging only violation trials gets an alert, not a crash."""
    db = _db([_session("s1", "rig1", 40)], [_trial("s1", 2, 1)])
    sent = run(db)
    [(info, minutes)] = _alerts(sent)
    assert (info["subject_fullname"], minutes) == ("s1", 40)
    assert _reported(db) == ["s1"]


def test_mixed_violation_only_and_stalled_sessions(run):
    """The outer merge leaves NaT for the violation-only session."""
    db = _db(
        [_session("s1", "rig1", 40), _session("s2", "rig2", 60)],
        [_trial("s1", 2, 1), _trial("s2", 30, 0), _trial("s2", 35, 1, trial_idx=9)],
    )
    got = sorted((info["subject_fullname"], m) for info, m in _alerts(run(db)))
    assert got == [("s1", 40), ("s2", 30)]


def test_alert_carries_last_live_stats(run):
    sent = run(_db([_session("s1", "rig1", 60)], [_trial("s1", 25, 0, trial_idx=7)]))
    [msg] = sent
    stats = _block(msg, 4)
    assert stats["total_trials"] == "7"
    assert stats["trial_idx"] == "7"
    assert "seconds_elapsed_last_valid_stat" in stats


def test_alerts_pair_session_with_its_own_stats(run):
    """Each alert tags its own researcher and marks its own session reported,
    whatever order the separate fetches come back in."""
    db = _db(
        [_session("s1", "rig1", 60), _session("s2", "rig2", 90)],
        [_trial("s1", 25, 0), _trial("s2", 50, 0)],
        # u2 and s2 first: the session info fetch comes back in the other order.
        users=[{"user_id": "u2", "slack": "U2"}, *U1],
        owners={"s2": "u2", "s1": "u1"},
    )
    alerts = _alerts(run(db))
    got = sorted((i["subject_fullname"], i["researcher"], m) for i, m in alerts)
    assert got == [("s1", "<@U1>", 25), ("s2", "<@U2>", 50)]
    assert _reported(db) == [info["subject_fullname"] for info, _ in alerts]


@pytest.mark.parametrize(
    "users",
    [
        pytest.param([{"user_id": "u1", "slack": None}], id="null-slack"),
        pytest.param([{"user_id": "u1", "slack": ""}], id="empty-slack"),
        pytest.param([], id="no-lab-user-row"),
    ],
)
def test_missing_slack_handle_still_alerts(run, users):
    db = _db([_session("s1", "rig1", 60)], [_trial("s1", 25, 0)], users=users)
    [(info, minutes)] = _alerts(run(db))
    assert (info["subject_fullname"], info["researcher"], minutes) == ("s1", "u1", 25)
    assert _reported(db) == ["s1"]


def test_subject_name_with_quote(run):
    name = "o'brien_mouse"
    db = _db([_session(name, "rig1", 60)], [_trial(name, 25, 0)])
    [(info, _)] = _alerts(run(db))
    assert info["subject_fullname"] == name


def test_first_session_counts_are_numeric(run, monkeypatch):
    """No Session rows yet: num_sessions must stay numeric, not object."""
    seen = {}
    original = pd.merge

    def spy(*args, **kwargs):
        out = original(*args, **kwargs)
        if "num_sessions" in out.columns:
            seen["dtype"] = out["num_sessions"].dtype
        return out

    db = _db(
        [_session("s1", "rig1", 60)],
        [_trial("s1", 25, 0)],
        counts=pd.DataFrame(columns=["subject_fullname", "num_sessions"]),
    )
    monkeypatch.setattr(lma.pd, "merge", spy)
    assert run(db) == []
    assert pd.api.types.is_numeric_dtype(seen["dtype"])


def test_duplicate_stats_rows_alert_once(run):
    """Two trials logged in the same second: one alert, with the later trial."""
    trial = _trial("s1", 25, 0)
    db = _db(
        [_session("s1", "rig1", 60), _session("s2", "rig2", 60)],
        [{**trial, "trial_idx": 11}, trial, _trial("s2", 30, 0)],
    )
    sent = run(db)
    assert sorted(i["subject_fullname"] for i, _ in _alerts(sent)) == ["s1", "s2"]
    assert sorted(_reported(db)) == ["s1", "s2"]
    [s1_msg] = [m for m in sent if _block(m, 2)["subject_fullname"] == "s1"]
    assert _block(s1_msg, 4)["trial_idx"] == "11"


def test_stats_row_not_found_still_alerts(run, monkeypatch):
    """The full-stats fetch finds nothing: still alert and mark reported."""
    db = _db([_session("s1", "rig1", 60)], [_trial("s1", 25, 0)])
    table = db.table
    monkeypatch.setattr(
        db,
        "table",
        lambda name: db.live.iloc[0:0] if name == "LiveSessionStats" else table(name),
    )
    [(info, minutes)] = _alerts(run(db))
    assert (info["subject_fullname"], minutes) == ("s1", 25)
    assert _reported(db) == ["s1"]

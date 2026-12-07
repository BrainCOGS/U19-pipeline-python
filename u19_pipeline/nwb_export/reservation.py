"""One reservation per NWB queue pass, recovered when its worker is gone.

The worker holds a DataJoint jobs-table reservation for a whole queue pass. A
worker that is killed (OOM, SIGKILL, reboot) never reaches its ``finally``, so
its row stays in ``~jobs`` and would block every later pass. Its database
connection closes with it, so a reservation whose connection is no longer open
is stale and can be removed.
"""

import os
import platform

_LIVE_CONNECTION = "SELECT ID FROM information_schema.PROCESSLIST WHERE ID = %s"


def _pid_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def clear_stale_reservation(jobs, table_name: str) -> bool:
    """Remove the queue reservation if its worker is gone; True if removed.

    The server lists another account's connections only to privileged users,
    so a reservation made by another account is left alone. On this host, a
    running PID also keeps the reservation, which covers a worker whose
    connection reconnected during a long conversion.
    """
    reserved = jobs & {"table_name": table_name, "status": "reserved"}
    rows = reserved.fetch("user", "host", "pid", "connection_id", as_dict=True)
    if len(rows) != 1 or rows[0]["user"] != jobs.connection.get_user():
        return False
    row = rows[0]
    if jobs.connection.query(_LIVE_CONNECTION, args=(row["connection_id"],)).fetchone():
        return False
    if row["host"] == platform.node() and _pid_running(row["pid"]):
        return False
    print(
        f"Clearing stale NWB queue reservation from {row['host']} "
        f"(pid {row['pid']}, connection {row['connection_id']})"
    )
    # Delete only that row, so a reservation another worker just made survives.
    (reserved & {"connection_id": row["connection_id"]}).delete_quick()
    return True


def reserve_queue_pass(jobs, table_name: str, key: dict) -> bool:
    """Reserve the queue pass, first clearing a reservation left by a dead worker."""
    return jobs.reserve(table_name, key) or (
        clear_stale_reservation(jobs, table_name) and jobs.reserve(table_name, key)
    )

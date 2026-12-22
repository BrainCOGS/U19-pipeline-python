"""Upgrade the existing NWB queue and DANDI tables in place. Run with the NWB worker stopped."""

import argparse
import re
from contextlib import closing

import datajoint as dj


SESSION_FIELDS = ("subject_fullname", "session_date", "session_number")
# Columns that tie DANDI keys, dandisets and uploads to one DANDI server.
DANDI_COLUMNS = {
    "dandi_credentials": (
        "dandi_instance=null: varchar(16)  # DANDI server the key is for ('production' or 'sandbox')",
        "dandi_username=null: varchar(255)  # DANDI account the key belongs to",
    ),
    "dandi_registered_dandiset": (
        "dandi_instance=null: varchar(16)  # DANDI server the dandiset is on",
    ),
    "nwb_export_job_dandi": (
        "dandi_instance=null: varchar(16)  # DANDI server the upload goes to",
    ),
}
# The server is part of each key: a user has one API key per server, and a file can
# go to both. Rows from before servers were recorded get a name no server has.
DANDI_KEYS = {
    "dandi_credentials": ("user_id", "dandi_instance"),
    "dandi_registered_dandiset": ("user_id", "dandi_instance", "dandiset_id"),
    "nwb_export_job_dandi": ("nwb_job_id", "dandi_instance"),
}
UNKNOWN_SERVER = "unknown"
REVIEW_DESCRIPTION = (
    "NWB file validated; ready for the user to review and upload to DANDI"
)


class QueueTable(dj.FreeTable):
    """Allow DataJoint to alter the existing queue using a revised definition."""

    definition = ""


def _legacy_constraint_changes(table):
    """Find constraints that DataJoint 0.14 cannot remove with Table.alter."""
    changes = []
    if any(
        set(info["attr_map"]).intersection(SESSION_FIELDS)
        for _, info in table.parents(foreign_key_info=True)
    ):
        # DataJoint exposes the relationship but not its database constraint name.
        with closing(
            table.connection.query(
                """
                SELECT constraint_name, column_name, referenced_table_name
                FROM information_schema.key_column_usage
                WHERE table_schema = %s AND table_name = %s
                  AND referenced_table_name IS NOT NULL
                """,
                args=(table.database, table.table_name),
            )
        ) as cursor:
            keys = cursor.fetchall()
        session_keys = {name for name, column, _ in keys if column in SESSION_FIELDS}
        for name in sorted(session_keys):
            columns = {(column, target) for key, column, target in keys if key == name}
            if columns != {(field, "session") for field in SESSION_FIELDS}:
                raise RuntimeError(f"Unexpected session foreign key {name!r}.")
            changes.append(f"DROP FOREIGN KEY `{name.replace('`', '``')}`")

    request_indexes = [
        columns for columns in table.heading.indexes if "request_id" in columns
    ]
    if request_indexes:
        if request_indexes != [("request_id",)]:
            raise RuntimeError("Unexpected composite index on preview request_id.")
        # Dropping the standalone preview column also drops its index.
        changes.append("DROP COLUMN request_id")
    return changes


def _context(table) -> dict:
    """Classes for the schema's tables, so describe() can name foreign keys."""
    schema = dj.Schema(
        table.database,
        connection=table.connection,
        create_schema=False,
        create_tables=False,
    )
    context = {}
    schema.spawn_missing_classes(context)
    return context


def _alter_columns(table, *, apply):
    context = _context(table)
    lines = []
    for line in table.describe(context=context).splitlines():
        attribute, separator, declaration = line.partition(":")
        name = attribute.split("=")[0].strip()
        if separator and name == "request_id":
            continue
        if separator and name in SESSION_FIELDS and not table.heading[name].nullable:
            line = f"{name}=null:{declaration}"
        lines.append(line)
    if "source_request" not in table.heading:
        lines.append(
            "source_request=null: longblob  # Versioned source snapshot for the worker"
        )

    table.definition = "\n".join(lines)
    print(
        f"DataJoint column definition for {table.full_table_name}:\n{table.definition}"
    )
    if apply:
        table.alter(prompt=False, context=context)


def upgrade(conn, schema_name: str, *, apply: bool) -> None:
    if re.fullmatch(r"[a-zA-Z0-9_]+", schema_name) is None:
        raise ValueError("Provide an existing NWB schema name.")
    _upgrade_job_table(conn, schema_name, apply=apply)
    _upgrade_dandi_tables(conn, schema_name, apply=apply)


def _upgrade_dandi_tables(conn, schema_name: str, *, apply: bool) -> None:
    for table_name, columns in DANDI_COLUMNS.items():
        table = QueueTable(conn, f"`{schema_name}`.`{table_name}`")
        if not table.is_declared:
            print(f"{table.full_table_name} does not exist; skipping.")
            continue
        missing = [c for c in columns if c.split("=")[0].strip() not in table.heading]
        rekey = tuple(table.primary_key) != DANDI_KEYS[table_name]
        if not missing and not rekey:
            print(f"{table.full_table_name} is already up to date.")
            continue
        if missing:
            context = _context(table)
            table.definition = "\n".join([table.describe(context=context), *missing])
            print(
                f"DataJoint column definition for {table.full_table_name}:\n{table.definition}"
            )
            if apply:
                table.alter(prompt=False, context=context)
        if rekey:
            _add_server_to_key(conn, table, DANDI_KEYS[table_name], apply=apply)

    statuses = QueueTable(conn, f"`{schema_name}`.`#nwb_export_status`")
    review = {"status_id": 3}
    current = (
        (statuses & review).fetch("status_description") if statuses.is_declared else []
    )
    if len(current) and current[0] != REVIEW_DESCRIPTION:
        print(f"Status 3 description becomes: {REVIEW_DESCRIPTION}")
        if apply:
            statuses.update1({**review, "status_description": REVIEW_DESCRIPTION})


def _add_server_to_key(conn, table, key: tuple, *, apply: bool) -> None:
    """Make the DANDI server part of the primary key, which Table.alter cannot do."""
    comment = next(
        column.split("#")[1].strip().replace("'", "''")
        for column in DANDI_COLUMNS[table.table_name]
        if column.startswith("dandi_instance")
    )
    before = key[key.index("dandi_instance") - 1]
    fill = (
        f"UPDATE {table.full_table_name} SET dandi_instance = '{UNKNOWN_SERVER}' "
        "WHERE dandi_instance IS NULL"
    )
    rekey = (
        f"ALTER TABLE {table.full_table_name} "
        f"MODIFY dandi_instance varchar(16) NOT NULL COMMENT '{comment}' AFTER `{before}`, "
        f"DROP PRIMARY KEY, ADD PRIMARY KEY ({', '.join(f'`{column}`' for column in key)})"
    )
    for statement in (fill, rekey):
        print(statement)
        if apply:
            conn.query(statement, reconnect=False).close()
    if apply and tuple(QueueTable(conn, table.full_table_name).primary_key) != key:
        raise RuntimeError(f"The key of {table.full_table_name} did not change.")


def _upgrade_job_table(conn, schema_name: str, *, apply: bool) -> None:
    full_name = f"`{schema_name}`.`nwb_export_job`"
    table = QueueTable(conn, full_name)
    if not table.is_declared:
        raise ValueError("The existing NWB job table could not be found.")
    if not all(field in table.heading for field in SESSION_FIELDS):
        raise RuntimeError(
            "The existing job table is missing expected session columns."
        )

    conn.dependencies.load()
    changes = _legacy_constraint_changes(table)
    if changes:
        statement = f"ALTER TABLE {full_name} " + ", ".join(changes)
        print(statement)
        if not apply:
            print(
                "DataJoint will then make session fields nullable, add source_request if needed, and remove preview request_id if present."
            )
            return
        conn.query(statement, reconnect=False).close()
        conn.dependencies.load()
        table = QueueTable(conn, full_name)

    if _is_current(table.heading):
        print(f"{full_name} is already up to date.")
        return
    _alter_columns(table, apply=apply)
    if apply and not _is_current(QueueTable(conn, full_name).heading):
        raise RuntimeError("The DataJoint column migration did not complete.")


def _is_current(heading) -> bool:
    return (
        "source_request" in heading
        and "request_id" not in heading
        and all(heading[field].nullable for field in SESSION_FIELDS)
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply", action="store_true", help="Apply the displayed migration."
    )
    parser.add_argument(
        "--schema", required=True, help="Existing NWB production schema name."
    )
    args = parser.parse_args()
    upgrade(dj.conn(), args.schema, apply=args.apply)

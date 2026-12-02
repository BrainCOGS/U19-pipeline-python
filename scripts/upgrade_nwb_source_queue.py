"""Upgrade the existing NWB queue in place. Run with the NWB worker stopped."""

import argparse
import re
from contextlib import closing

import datajoint as dj


SESSION_FIELDS = ("subject_fullname", "session_date", "session_number")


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


def _alter_columns(table, *, apply):
    schema = dj.Schema(
        table.database,
        connection=table.connection,
        create_schema=False,
        create_tables=False,
    )
    context = {}
    schema.spawn_missing_classes(context)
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

    if (
        "source_request" in table.heading
        and "request_id" not in table.heading
        and all(table.heading[field].nullable for field in SESSION_FIELDS)
    ):
        print(f"{full_name} is already up to date.")
        return
    _alter_columns(table, apply=apply)
    if apply:
        heading = QueueTable(conn, full_name).heading
        if (
            "source_request" not in heading
            or "request_id" in heading
            or any(not heading[field].nullable for field in SESSION_FIELDS)
        ):
            raise RuntimeError("The DataJoint column migration did not complete.")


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

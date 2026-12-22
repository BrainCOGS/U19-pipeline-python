"""The queue upgrade puts the DANDI server in the key of the three DANDI tables."""

import datajoint as dj
import pytest

from scripts import upgrade_nwb_source_queue as upgrade

pytestmark = pytest.mark.db
TABLES = {
    "dandi_credentials": "user_id varchar(64) NOT NULL, dandi_api_key varchar(256), PRIMARY KEY (user_id)",
    "dandi_registered_dandiset": "user_id varchar(64) NOT NULL, dandiset_id varchar(32) NOT NULL, "
    "is_default tinyint, PRIMARY KEY (user_id, dandiset_id)",
    "nwb_export_job_dandi": "nwb_job_id int NOT NULL, dandiset_id varchar(32) NOT NULL, "
    "upload_status tinyint NOT NULL, PRIMARY KEY (nwb_job_id), "
    "FOREIGN KEY (nwb_job_id) REFERENCES nwb_export_job (nwb_job_id)",
}
ROWS = {
    "dandi_credentials": "('u', 'k', {})",
    "dandi_registered_dandiset": "('u', '000111', 1, {})",
    "nwb_export_job_dandi": "(1, '000111', 0, {})",
}


@pytest.fixture
def schema(nwb):
    """A throwaway schema on the database ``nwb`` checked; removed afterwards."""
    connection = dj.conn()
    name = "u19_test_nwb_upgrade_keys"
    connection.query(f"DROP DATABASE IF EXISTS {name}")
    connection.query(f"CREATE DATABASE {name}")
    connection.query(
        f"CREATE TABLE {name}.nwb_export_job (nwb_job_id int NOT NULL PRIMARY KEY) ENGINE=InnoDB"
    )
    connection.query(f"INSERT INTO {name}.nwb_export_job VALUES (1)")
    yield connection, name
    connection.query(f"DROP DATABASE {name}")


@pytest.mark.parametrize("server", [None, "NULL", "'sandbox'"])
def test_rows_survive_and_both_servers_fit(schema, capsys, server):
    """From the first layout, and from the one with an optional server column."""
    connection, name = schema
    for table, definition in TABLES.items():
        column = "" if server is None else "dandi_instance varchar(16) DEFAULT NULL, "
        head, key = definition.split("PRIMARY KEY", 1)
        connection.query(
            f"CREATE TABLE {name}.{table} ({head}{column}PRIMARY KEY{key}) ENGINE=InnoDB".replace(
                "REFERENCES nwb", f"REFERENCES {name}.nwb"
            )
        )
        row = ROWS[table].format(server or "")
        connection.query(f"INSERT INTO {name}.{table} VALUES {row.replace(', )', ')')}")

    def rows():
        return {
            table: connection.query(
                f"SELECT * FROM {name}.{table}", as_dict=True
            ).fetchall()
            for table in TABLES
        }

    before = rows()
    upgrade._upgrade_dandi_tables(connection, name, apply=False)
    assert rows() == before
    upgrade._upgrade_dandi_tables(connection, name, apply=True)
    after = rows()
    expected = "sandbox" if server == "'sandbox'" else "unknown"
    for table in TABLES:
        assert len(after[table]) == 1
        kept = {**before[table][0], "dandi_instance": expected}
        assert kept.items() <= after[table][0].items()
        found = dj.FreeTable(connection, f"`{name}`.`{table}`").primary_key
        assert tuple(found) == upgrade.DANDI_KEYS[table]
        columns = ", ".join(after[table][0])
        copy = columns.replace("dandi_instance", "'production'")
        connection.query(
            f"INSERT INTO {name}.{table} ({columns}) SELECT {copy} FROM {name}.{table}"
        )
    capsys.readouterr()
    upgrade._upgrade_dandi_tables(connection, name, apply=True)
    assert capsys.readouterr().out.count("already up to date") == len(TABLES)
    assert all(len(found) == 2 for found in rows().values())

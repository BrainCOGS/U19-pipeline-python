"""Every table definition in ``u19_pipeline`` must survive DataJoint's declare.

``Table.declare`` builds the CREATE TABLE statement and then calls
``sql.format(database=...)`` on it, so a literal ``{`` or ``}`` in a definition
(a default such as ``"{}"`` or a comment such as ``{key: value}``) raises
``IndexError``/``KeyError``. Tables are declared when their module is imported,
so one such definition breaks ``import u19_pipeline.<module>`` (and every cron
job that imports it) until the table exists in the database.

The definitions are read from the source with ``ast``: importing the modules
would need a database connection. Foreign keys (``->`` lines) need the
referenced tables' headings, so each is replaced by a plain attribute; they
cannot hold braces. A few old definitions (tables that already exist and are
never declared again) don't parse; for those the definition text itself is
formatted, which fails on the same braces.
"""

import ast
import warnings
from pathlib import Path

import pytest
from datajoint.declare import declare
from datajoint.errors import DataJointError

PACKAGE = Path(__file__).resolve().parents[2] / "u19_pipeline"


def _definitions():
    for path in sorted(PACKAGE.rglob("*.py")):
        with warnings.catch_warnings():
            # Some modules have invalid escapes in regexes; not this test's concern.
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(path.read_text(encoding="utf-8"))
        for cls in ast.walk(tree):
            if not isinstance(cls, ast.ClassDef):
                continue
            for node in cls.body:
                if (
                    isinstance(node, ast.Assign)
                    and any(
                        getattr(t, "id", None) == "definition" for t in node.targets
                    )
                    and isinstance(node.value, ast.Constant)
                    and isinstance(node.value.value, str)
                ):
                    rel = path.relative_to(PACKAGE.parent).as_posix()
                    yield pytest.param(node.value.value, id=f"{rel}::{cls.name}")


def _declare_sql(definition):
    """The CREATE TABLE statement, before Table.declare formats it."""
    lines = [
        f"fk_{i} : int" if line.strip().startswith("->") else line
        for i, line in enumerate(definition.splitlines())
    ]
    text = "\n".join(lines)
    try:
        sql, _ = declare("`{database}`.`test_table`", text, context={})
    except DataJointError:
        return text
    return sql


DEFINITIONS = list(_definitions())


def test_definitions_are_found():
    names = {p.id for p in DEFINITIONS}
    assert "u19_pipeline/lab.py::SpikeInterfaceGuiLayout" in names
    assert len(names) > 100


@pytest.mark.parametrize("definition", DEFINITIONS)
def test_declare_sql_formats(definition):
    # The same call Table.declare makes after building the statement.
    _declare_sql(definition).format(database="test_db")


@pytest.mark.parametrize(
    "definition",
    [
        'a : int\n---\nb="{}" : varchar(10)',
        "a : int\n---\nb : varchar(10)  # {key: value}",
        "# table {comment}\na : int",
        "a : int\n---\nindex : int  # {key: value}",  # does not parse; text is checked
    ],
)
def test_braces_break_declare(definition):
    with pytest.raises((IndexError, KeyError)):
        _declare_sql(definition).format(database="test_db")

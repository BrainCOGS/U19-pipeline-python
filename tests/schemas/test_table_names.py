"""Table classes must map to distinct database tables and MATLAB classes.

DataJoint for MATLAB finds a class's table by turning every table name in the
schema into a class name: it drops the tier prefix (``#``, ``_``, ``__``, ``~``)
and CamelCases the rest, so ``_session_block__trial`` (the part table
``SessionBlock.Trial``) and ``_session_block_trial`` (an imported table
``SessionBlockTrial``) both become ``SessionBlockTrial``, and the later one in
the table list wins. When a Python definition declared ``SessionBlockTrial``
next to the existing part table, MATLAB's ``acquisition.SessionBlockTrial``
silently switched to the new, empty table, and every insert into tables that
reference the part table failed its foreign key.

The table names are derived from the source with ``ast`` (importing the modules
would need a database), with DataJoint's naming rules.
"""

import ast
import re
import warnings
from collections import defaultdict
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[2] / "u19_pipeline"

TIER_PREFIX = {"Manual": "", "Lookup": "#", "Imported": "_", "Computed": "__"}


def _snake(name):
    """DataJoint's from_camel_case."""
    return re.sub(
        r"(\B[A-Z])|(\b[A-Z])",
        lambda m: ("_" if m.group(1) else "") + m.group(0).lower(),
        name,
    )


def _matlab_class(table_name):
    """The class name DataJoint for MATLAB gives a table (dj.internal.toCamelCase)."""
    stripped = re.sub(r"^(#|__|_|~)", "", table_name)
    return re.sub(r"(^|[_\W]+)([a-zA-Z])", lambda m: m.group(2).upper(), stripped)


def _tier(cls):
    for base in cls.bases:
        name = (
            base.attr if isinstance(base, ast.Attribute) else getattr(base, "id", None)
        )
        if name in TIER_PREFIX or name == "Part":
            return name
    return None


def _is_table(cls):
    return any(getattr(d, "id", None) == "schema" for d in cls.decorator_list)


def _tables(source):
    """(python name, table name) for every @schema class and its parts."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", SyntaxWarning)
        tree = ast.parse(source)
    for cls in tree.body:
        if not isinstance(cls, ast.ClassDef) or not _is_table(cls):
            continue
        tier = _tier(cls)
        if tier not in TIER_PREFIX:
            continue
        master = TIER_PREFIX[tier] + _snake(cls.name)
        yield cls.name, master
        for part in cls.body:
            if isinstance(part, ast.ClassDef) and _tier(part) == "Part":
                yield f"{cls.name}.{part.name}", f"{master}__{_snake(part.name)}"


def _modules():
    for path in sorted(PACKAGE.glob("*.py")):
        tables = list(_tables(path.read_text(encoding="utf-8")))
        if tables:
            yield pytest.param(tables, id=path.name)


@pytest.mark.parametrize("tables", list(_modules()))
def test_tables_map_to_distinct_matlab_classes(tables):
    by_matlab_class = defaultdict(list)
    for python_name, table_name in tables:
        by_matlab_class[_matlab_class(table_name)].append(
            f"{python_name} ({table_name})"
        )
    clashes = {k: v for k, v in by_matlab_class.items() if len(v) > 1}
    assert not clashes, f"Tables that DataJoint for MATLAB cannot tell apart: {clashes}"


def test_session_block_trial_is_the_existing_part_table():
    tables = dict(_tables((PACKAGE / "acquisition.py").read_text(encoding="utf-8")))
    assert tables.get("SessionBlock.Trial") == "_session_block__trial"
    assert "SessionBlockTrial" not in tables


def test_towers_block_trial_references_the_part_table():
    source = (PACKAGE / "behavior.py").read_text(encoding="utf-8")
    assert "-> acquisition.SessionBlock.Trial" in source
    assert "-> acquisition.SessionBlockTrial" not in source


@pytest.mark.parametrize(
    ("table_name", "matlab_class"),
    [
        ("_session_block__trial", "SessionBlockTrial"),
        ("_session_block_trial", "SessionBlockTrial"),
        ("#task_level_parameter_set", "TaskLevelParameterSet"),
        ("__towers_session_psych", "TowersSessionPsych"),
    ],
)
def test_matlab_class_names(table_name, matlab_class):
    assert _matlab_class(table_name) == matlab_class


@pytest.mark.parametrize(
    ("class_name", "snake"),
    [
        ("SessionBlockTrial", "session_block_trial"),
        ("Trial", "trial"),
        ("TowersBlock", "towers_block"),
    ],
)
def test_snake_case(class_name, snake):
    assert _snake(class_name) == snake

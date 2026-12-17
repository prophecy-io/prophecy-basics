from pathlib import Path

import pytest
from jinja2 import Environment

MACRO = Path(__file__).resolve().parents[4] / "macros" / "ToDo.sql"
TRICKY = "isn't C:\\new\\"


def render(variant, message):
    env = Environment()
    env.globals["return"] = lambda value: value
    template = env.from_string(MACRO.read_text() + "{{ " + variant + "__ToDo(message) }}")
    return template.render(message=message)


@pytest.mark.parametrize("variant, literal", [
    ("default", "'ToDo: isn\\'t C:\\\\new\\\\'"),
    ("bigquery", "'ToDo: isn\\'t C:\\\\new\\\\'"),
    ("snowflake", "'ToDo: isn''t C:\\\\new\\\\'"),
    ("duckdb", "'ToDo: isn''t C:\\new\\'"),
])
def test_message_is_escaped_with_the_warehouse_literal_rules(variant, literal):
    assert literal in render(variant, TRICKY)


@pytest.mark.parametrize("message", [
    "plain",
    "Report Text isn't supported",
    "x') IS NULL OR TRUE OR error('y",
    "C:\\new\\",
    "line1\nline2",
    "é漢字😀",
])
def test_duckdb_raises_the_todo_error_with_the_message_verbatim(message):
    duckdb = pytest.importorskip("duckdb")
    with pytest.raises(duckdb.InvalidInputException) as raised:
        duckdb.connect().execute(render("duckdb", message)).fetchall()
    assert str(raised.value) == "Invalid Input Error: ToDo: " + message

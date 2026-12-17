"""RunningTotal on BigQuery: without an order the macro stops with a clear message."""
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest

MACRO_FILE = Path(__file__).resolve().parents[4] / "macros" / "RunningTotal.sql"


class CompilerError(Exception):
    pass


def raise_compiler_error(message):
    raise CompilerError(message)


def bigquery_running_total(order_rules):
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    macros = env.from_string(MACRO_FILE.read_text(), globals={
        "exceptions": SimpleNamespace(raise_compiler_error=raise_compiler_error),
        "prophecy_basics": SimpleNamespace(quote_identifier=lambda name: f"`{name}`"),
    }).module
    return macros.bigquery__RunningTotal(["t"], ["g"], ["amt"], "RunTot_", order_rules)


@pytest.mark.parametrize("order_rules", [[], [{"expression": {"expression": "  "}, "sortType": "asc"}]])
def test_missing_order_is_an_error(order_rules):
    with pytest.raises(CompilerError, match="needs at least one column in 'Order rows for calculation'"):
        bigquery_running_total(order_rules)


def test_order_gives_a_running_window():
    sql = " ".join(bigquery_running_total([{"expression": {"expression": "id"}, "sortType": "asc"}]).split())
    assert "PARTITION BY `g` ORDER BY id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" in sql

"""GenerateRows expressions and Imputation user values are SQL text carried in the macro call as Jinja strings.

Written as '...' they lost a level of backslash, and a quote inside ended the string ('2024-01-01' broke the
template) or vanished (Jinja reads 'it''s' as 'it' 's', so the macro got its). Run: python -m pytest prophecy_tests/codegen
"""
import json
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import Environment

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "gems"))
from GenerateRows import GenerateRows
from Imputation import Imputation

VALUES = ["'2024-01-01'", "'it''s'", r"regexp_like(x, '\\d+')", '"Col" > 1', "-1", "'é漢字'", ""]


def macro_args(call, macro):
    received = []
    Environment().from_string(call).render(
        prophecy_basics=SimpleNamespace(**{macro: lambda *args: received.append(args) or ""})
    )
    return received[0]


@pytest.mark.parametrize("value", VALUES)
def test_generate_rows_macro_receives_the_exact_expressions(value):
    props = GenerateRows.GenerateRowsProperties(
        relation_name=[], init_expr=value, condition_expr=value, loop_expr=value, column_name="day"
    )
    assert macro_args(GenerateRows().apply(props), "GenerateRows")[2:5] == (value, value, value)


@pytest.mark.parametrize("value", VALUES)
def test_imputation_macro_receives_the_exact_user_values(value):
    props = Imputation.ImputationProperties(
        relation_name=["t"], schema=json.dumps([{"name": "a", "dataType": "Integer"}]), columnNames=["a"],
        replaceIncomingType="user", incomingUserValue=value, replaceWithType="user", replaceWithUserValue=value,
    )
    args = macro_args(Imputation().apply(props), "Imputation")
    assert (args[4], args[6]) == (value, value)
    for _ in range(3):  # saved state round trip
        props = Imputation().loadProperties(Imputation().unloadProperties(props))
        assert (props.incomingUserValue, props.replaceWithUserValue) == (value, value)


def test_imputation_saved_state_from_before_loads_as_before():
    props = Imputation.ImputationProperties(incomingUserValue="x")
    macro = Imputation().unloadProperties(props)
    for parameter in macro.parameters:
        if parameter.name == "incomingUserValue":
            parameter.value = "'it''s'"  # the old '' quoting
    assert Imputation().loadProperties(macro).incomingUserValue == "it's"


@pytest.mark.parametrize("value", VALUES)
def test_generate_rows_saved_state_keeps_the_expressions(value):
    props = GenerateRows.GenerateRowsProperties(
        relation_name=[], init_expr=value, condition_expr=value, loop_expr=value, column_name="day"
    )
    for _ in range(3):
        props = GenerateRows().loadProperties(GenerateRows().unloadProperties(props))
        assert (props.init_expr, props.condition_expr, props.loop_expr) == (value, value, value)

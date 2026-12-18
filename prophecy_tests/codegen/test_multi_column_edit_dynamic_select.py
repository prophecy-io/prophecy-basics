r"""MultiColumnEdit and DynamicSelect carry their SQL expression into the macro call as a Jinja string literal.

Jinja decodes backslash escapes in a string token, so the SQL must be written escaped: unescaped, a regex such as
'\\s' reached the warehouse as '\s' (Snowflake then reads 's'), and a double quote ended the string. Same checks as
test_multi_column_rename.py. Run: python -m pytest prophecy_tests/codegen
"""
import ast
from dataclasses import replace
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import Environment

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "gems"))
from MultiColumnEdit import MultiColumnEdit, BasicMacroProperties, MacroParameter
from DynamicSelect import DynamicSelect

EXPRESSIONS = [
    r"regexp_replace(column_value, '(?i)\\s+', '_')",
    r"REGEXP_REPLACE(column_value, '\\.', '')",
    r"REPLACE(column_value, '\\n\\t\\b', '_')",
    "UPPER(column_value)",
    'CONCAT(column_value, \'"\')',
    '"column_value"',
    '\\"column_value\\"',
    "REPLACE(\n\tcolumn_value, 'a', '_')",
    "REPLACE(column_value, 'é漢字😀', '_')",
    "",
]

EDIT_ARGUMENTS = ("relation_name", "expressionToBeApplied", "allColumnNames", "columnNames",
                  "changeOutputFieldName", "prefixSuffixOption", "prefixSuffixToBeAdded")
SELECT_ARGUMENTS = ("relation_name", "schema", "targetTypes", "selectUsing", "customExpression")
SCHEMA = json.dumps([{"name": "ROWCOUNT"}])


def edit_properties(expression):
    return MultiColumnEdit.MultiColumnEditProperties(
        relation_name=["input"], schema=SCHEMA, columnNames=["ROWCOUNT"], expressionToBeApplied=expression,
        changeOutputFieldName=False, prefixSuffixOption="Prefix", prefixSuffixToBeAdded="",
    )


def select_properties(expression):
    return DynamicSelect.DynamicSelectProperties(
        relation_name=["input"], schema="['ROWCOUNT']", targetTypes="['String']",
        selectUsing="SELECT_EXPR", customExpression=expression, strTypeChecked=True,
    )


def source_properties(call, names, extra=()):
    # Scala WrapperMacro passes source tokens, not evaluated Python values.
    source = call[2:-2].strip()
    args = ast.parse(source, mode="eval").body.args
    return BasicMacroProperties(parameters=[
        MacroParameter(name, ast.get_source_segment(source, arg)) for name, arg in zip(names, args)
    ] + list(extra))


def rendered_argument(call, macro, index):
    received = []
    capture = SimpleNamespace(**{macro: lambda *args: received.append(args) or ""})
    Environment().from_string(call).render(prophecy_basics=capture)
    return received[0][index]


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_multi_column_edit_macro_receives_the_exact_sql(expression):
    call = MultiColumnEdit().apply(edit_properties(expression))
    assert rendered_argument(call, "MultiColumnEdit", 1) == expression


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_dynamic_select_macro_receives_the_exact_sql(expression):
    call = DynamicSelect().apply(select_properties(expression))
    assert rendered_argument(call, "DynamicSelect", 4) == expression


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_multi_column_edit_code_and_saved_state_round_trips_keep_the_sql(expression):
    gem = MultiColumnEdit()
    props = edit_properties(expression)
    for _ in range(5):
        props = gem.loadProperties(
            source_properties(gem.apply(props), EDIT_ARGUMENTS, [MacroParameter("schema", SCHEMA)])
        )
        assert props.expressionToBeApplied == expression
        assert props.prefixSuffixOption == "Prefix"
        props = gem.loadProperties(gem.unloadProperties(props))
        assert props.expressionToBeApplied == expression


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_dynamic_select_code_and_saved_state_round_trips_keep_the_sql(expression):
    gem = DynamicSelect()
    props = select_properties(expression)
    for _ in range(5):
        props = gem.loadProperties(source_properties(gem.apply(props), SELECT_ARGUMENTS))
        assert props.customExpression == expression
        assert props.selectUsing == "SELECT_EXPR"
        props = gem.loadProperties(gem.unloadProperties(props))
        assert props.customExpression == expression
        assert props.selectUsing == "SELECT_EXPR"


def test_code_written_before_the_escaping_loads_with_the_meaning_it_ran_with():
    # '"...\\s..."' rendered '\s': loading keeps that, and re-generating renders the same SQL
    gem = MultiColumnEdit()
    macro = source_properties(gem.apply(edit_properties("unused")), EDIT_ARGUMENTS, [MacroParameter("schema", SCHEMA)])
    for parameter in macro.parameters:
        if parameter.name == "expressionToBeApplied":
            parameter.value = r'"regexp_replace(column_value, \'\\s\', \'_\')"'
    loaded = gem.loadProperties(macro).expressionToBeApplied
    assert loaded == r"regexp_replace(column_value, '\s', '_')"
    assert rendered_argument(gem.apply(replace(edit_properties(loaded))), "MultiColumnEdit", 1) == loaded


def test_multi_column_edit_config_reference_still_goes_in_as_a_jinja_expression():
    gem = MultiColumnEdit()
    call = gem.apply(edit_properties("{{ var('edit_expression') }}"))
    assert "var('edit_expression')" in call and "\"{{" not in call
    macro = source_properties(call, EDIT_ARGUMENTS, [MacroParameter("schema", SCHEMA)])
    loaded = gem.loadProperties(macro)
    assert loaded.expressionToBeApplied == "{{ var('edit_expression') }}"
    assert gem.apply(loaded) == call

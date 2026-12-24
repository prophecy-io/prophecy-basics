"""Imputation: validate() errors on configurations that cannot produce a table and warns about likely mistakes."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from prophecy.cb.sql.MacroBuilderBase import SeverityLevelEnum

CODE = ("{{ prophecy_basics.Imputation(['source'], [{\"name\": \"qty\", \"dataType\": \"Integer\"}], ['qty'], "
        "'null_val', '', 'average', '', false, false) }}")
SCHEMA = json.dumps([
    {"name": "qty", "dataType": "Integer"},
    {"name": "city", "dataType": "String"},
    {"name": "day", "dataType": "Date"},
])


@pytest.fixture
def check(reopen):
    gem, props = reopen(CODE)

    def _check(**changes):
        changes.setdefault("schema", SCHEMA)
        context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")
        component = SimpleNamespace(properties=replace(props, **changes))
        return [(d.severity, d.path, d.message) for d in gem.validate(context, component) if d.path.startswith("component.properties.")]

    return _check


def only(found, severity, path):
    assert len(found) == 1, found
    assert found[0][:2] == (severity, path)
    return found[0][2]


def test_valid_configuration_has_no_diagnostics(check):
    assert check() == []


def test_columns_without_a_known_input_schema_is_an_error(check):
    for schema in ("", "[]"):
        message = only(check(schema=schema), SeverityLevelEnum.Error, "component.properties.columnNames")
        assert "Connect an input" in message


def test_missing_columns_message_is_plain_english(check):
    message = only(check(columnNames=["nope", "gone"]), SeverityLevelEnum.Error, "component.properties.columnNames")
    assert "nope, gone" in message and "[" not in message and "reconnect" in message.lower()


def test_imputed_value_column_clashing_with_an_input_column_is_an_error(check):
    schema = json.dumps([{"name": "qty", "dataType": "Integer"}, {"name": "QTY_imputedvalue", "dataType": "Integer"}])
    message = only(check(schema=schema, outputImputedAsSeparateField=True),
                   SeverityLevelEnum.Error, "component.properties.outputImputedAsSeparateField")
    assert "QTY_imputedvalue" in message and "rename" in message.lower()
    assert check(schema=schema) == []


def test_indicator_column_clashing_with_an_input_column_is_an_error(check):
    schema = json.dumps([{"name": "qty", "dataType": "Integer"}, {"name": "qty_Indicator", "dataType": "Integer"}])
    message = only(check(schema=schema, includeImputedIndicator=True),
                   SeverityLevelEnum.Error, "component.properties.includeImputedIndicator")
    assert "qty_Indicator" in message and "rename" in message.lower()
    assert check(schema=schema) == []


@pytest.mark.parametrize("side, path", [
    ("incoming", "component.properties.incomingUserValue"),
    ("replacement", "component.properties.replaceWithUserValue"),
])
def test_unquoted_text_value_is_a_warning(check, side, path):
    changes = (dict(replaceIncomingType="user", incomingUserValue="N/A", replaceWithType="mode") if side == "incoming"
               else dict(replaceWithType="user", replaceWithUserValue="N/A"))
    message = only(check(columnNames=["city"], **changes), SeverityLevelEnum.Warning, path)
    assert "single quotes" in message


def test_quoted_text_value_has_no_warning(check):
    assert check(columnNames=["city"], replaceIncomingType="user", incomingUserValue="'N/A'",
                 replaceWithType="user", replaceWithUserValue="'none'") == []


def test_unquoted_date_and_number_values_have_no_warning(check):
    assert check(columnNames=["day", "qty"], replaceWithType="user", replaceWithUserValue="2024-01-01") == []


def test_average_or_median_on_a_text_column_is_a_warning(check):
    for kind in ("average", "median"):
        message = only(check(columnNames=["city", "qty"], replaceWithType=kind),
                       SeverityLevelEnum.Warning, "component.properties.replaceWithType")
        assert "city" in message and "qty" not in message and "Mode" in message


def test_average_on_a_numeric_column_has_no_warning(check):
    assert check(columnNames=["qty"], replaceWithType="average") == []
    assert check(columnNames=["qty"], replaceWithType="median") == []


def test_boolean_with_average_warns_but_decimal_with_median_does_not(check):
    schema = json.dumps([{"name": "flag", "dataType": "Boolean"}, {"name": "amt", "dataType": "Decimal(10,2)"}])
    message = only(check(schema=schema, columnNames=["flag"], replaceWithType="average"),
                   SeverityLevelEnum.Warning, "component.properties.replaceWithType")
    assert "flag" in message
    assert check(schema=schema, columnNames=["amt"], replaceWithType="median") == []


def test_type_name_merely_containing_int_is_not_numeric(check):
    schema = json.dumps([{"name": "gap", "dataType": "Interval"}])
    message = only(check(schema=schema, columnNames=["gap"], replaceWithType="average"),
                   SeverityLevelEnum.Warning, "component.properties.replaceWithType")
    assert "gap" in message


def test_all_clashing_columns_are_named_in_one_error(check):
    schema = json.dumps([{"name": "qty", "dataType": "Integer"}, {"name": "amt", "dataType": "Integer"},
                         {"name": "qty_Indicator", "dataType": "Integer"}, {"name": "AMT_indicator", "dataType": "Integer"}])
    message = only(check(schema=schema, columnNames=["qty", "amt"], includeImputedIndicator=True),
                   SeverityLevelEnum.Error, "component.properties.includeImputedIndicator")
    assert "qty_Indicator" in message and "AMT_indicator" in message

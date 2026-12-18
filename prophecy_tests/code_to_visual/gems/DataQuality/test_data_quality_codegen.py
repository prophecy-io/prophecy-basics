"""DataQuality: the generated macro call and the saved parameters stay exactly as written here."""
from dataclasses import replace

import pytest

SCHEMA = '[{"name": "id", "dataType": "Integer"}]'
RULES = ("[{'checkType': 'not_null', 'columns': ['id', 'email']}, "
         "{'checkType': 'unique', 'columns': ['id'], 'uniqueMode': 'keep_first', "
         "'orderColumns': [{'column': 'updated_at', 'direction': 'desc'}], 'reasonCode': 'DUP'}, "
         "{'checkType': 'value_range', 'columns': ['amount'], 'minValue': '0', 'maxValue': '100', "
         "'checkName': 'Amount'}]")


def call(mode, on_failure="block", max_failed_rows="5", codes="true"):
    return (f"{{{{ prophecy_basics.DataQuality(['orders'], '{SCHEMA}', {RULES}, "
            f"'{mode}', '{on_failure}', '{max_failed_rows}', {codes}) }}}}")


@pytest.fixture
def gem(project):
    return project.gems[("prophecy_basics", "DataQuality")].instance


@pytest.fixture
def props(gem):
    import sys
    module = sys.modules[type(gem).__module__]
    rules = [
        gem.AddValidationRule(checkType="not_null", columns=["id", "email"]),
        gem.AddValidationRule(
            checkType="unique", columns=["id"], uniqueMode="keep_first", reasonCode="DUP",
            sortColumns=[module.SortColumn(module.SortColumnExpr("updated_at", "col"), "desc")]),
        gem.AddValidationRule(checkType="value_range", columns=["amount"], minValue="0", maxValue="100",
                              checkName="Amount"),
    ]
    return gem.DataQualityProperties(
        relation_name=["orders"], schema=SCHEMA, rules=rules, output_mode="all",
        on_failure="block", max_failed_rows=" 5 ", add_failed_codes=True)


def test_one_macro_call_per_output_port(gem, props):
    assert gem.applyMulti(props, ["out0", "out1", "out2"]) == [
        call("passed"), call("failed"), call("errors")]


def test_saved_parameters(gem, props):
    parameters = [(p.name, p.value) for p in gem.unloadProperties(props).parameters]
    assert parameters == [
        ("relation_name", "['orders']"),
        ("schema", repr(SCHEMA)),
        ("rules", RULES),
        ("output_mode", "'all'"),
        ("on_failure", "'block'"),
        ("max_failed_rows", "'5'"),
        ("add_failed_codes", "true"),
    ]


def test_saved_parameters_round_trip(gem, props, saved_state):
    reloaded = saved_state.load(gem, saved_state.unload(gem, props))
    assert saved_state.unload(gem, reloaded) == saved_state.unload(gem, props)
    assert (reloaded.relation_name, reloaded.schema, reloaded.output_mode, reloaded.on_failure,
            reloaded.max_failed_rows, reloaded.add_failed_codes) == (
        ["orders"], SCHEMA, "all", "block", "5", True)


def test_max_failed_rows_is_dropped_when_continuing(gem, props, saved_state):
    carrying = replace(props, on_failure="continue")
    assert gem.apply(carrying) == call("all", on_failure="continue", max_failed_rows="")
    assert saved_state.unload(gem, carrying)["max_failed_rows"] == "''"

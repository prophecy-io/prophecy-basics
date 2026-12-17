import json

import pytest

from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

FIELDS = [("id", "Integer"), ("name", "String"), ("amt", "Double")]


@pytest.fixture
def gem(project):
    return project.gems[("prophecy_basics", "DataQuality")].instance


def rule(gem, **fields):
    return gem.AddValidationRule(**fields)


def props(gem, **fields):
    return gem.DataQualityProperties(**fields)


def diagnostics(gem, settings, fields=FIELDS):
    schema = json.dumps({"fields": [{"name": n, "dataType": {"type": t}} for n, t in fields]})
    component = Component(
        id="c1",
        component="DataQuality",
        metadata=SqlNodeMetadata(label="DQ"),
        ports=NodePorts(
            inputs=[NodePort(id="in0", slug="in0", schema=schema)],
            outputs=[NodePort(id=f"out{i}", slug=f"out{i}") for i in range(3)],
        ),
        properties=settings,
    )
    context = SqlContext(
        graph=SqlGraph(
            connections=[NodeConnection(id="k", source="n0", sourcePort="out0", target="c1", targetPort="in0")],
            nodes={"n0": SqlNodeMetadata(label="orders")},
        ),
        projectName="prophecy_basics",
        projectMacros=[],
        dependencyProjectMacros={},
    )
    component = gem.onChange(context, component, component)
    return gem.validate(context, component)


def messages(gem, settings, path_prefix, fields=FIELDS):
    return [d.message for d in diagnostics(gem, settings, fields) if d.path.startswith(path_prefix)]


RULES = "component.properties.rules"


def test_superscript_digit_is_reported_not_raised(gem):
    found = messages(gem, props(gem, rules=[rule(gem, checkType="row_count", minValue="²", maxValue="5")]), RULES)
    assert any("whole number" in m and "²" in m for m in found)


def test_arabic_indic_digit_is_rejected_for_row_count(gem):
    found = messages(gem, props(gem, rules=[rule(gem, checkType="row_count", minValue="٣")]), RULES)
    assert any("whole number" in m for m in found)


def test_arabic_indic_digit_is_rejected_for_max_failed_rows(gem):
    settings = props(gem, rules=[rule(gem, columns=["id"])], on_failure="fail", max_failed_rows="٣")
    assert any("whole number" in m for m in messages(gem, settings, "component.properties.max_failed_rows"))


def test_input_column_named_like_an_internal_alias_is_reported(gem):
    fields = FIELDS + [("_dq_passed", "Boolean")]
    found = messages(gem, props(gem, rules=[rule(gem, columns=["id"])]), RULES, fields)
    assert any("_dq_passed" in m and "Rename it" in m for m in found)


def test_other_dq_prefixed_input_column_is_accepted(gem):
    fields = FIELDS + [("_dq_note", "String")]
    assert messages(gem, props(gem, rules=[rule(gem, columns=["id"])]), RULES, fields) == []


def test_failed_codes_column_is_reserved_only_when_codes_are_added(gem):
    fields = FIELDS + [("_dq_failed_codes", "String")]
    without_codes = props(gem, rules=[rule(gem, columns=["id"])])
    with_codes = props(gem, rules=[rule(gem, columns=["id"])], add_failed_codes=True)
    assert messages(gem, without_codes, RULES, fields) == []
    assert any("_dq_failed_codes" in m for m in messages(gem, with_codes, RULES, fields))


def test_present_column_is_reserved_only_when_stopping_on_failure(gem):
    fields = FIELDS + [("_dq_present", "Integer")]
    continuing = props(gem, rules=[rule(gem, columns=["id"])])
    stopping = props(gem, rules=[rule(gem, columns=["id"])], on_failure="fail")
    assert messages(gem, continuing, RULES, fields) == []
    assert any("_dq_present" in m for m in messages(gem, stopping, RULES, fields))


def test_missing_column_message_has_no_list_syntax(gem):
    found = messages(gem, props(gem, rules=[rule(gem, columns=["nope", "gone"])]), RULES)
    assert found == ["Check 1: column(s) nope, gone are not in the input"]


def test_leading_dot_bound_on_number_column_explains_the_format(gem):
    settings = props(gem, rules=[rule(gem, checkType="value_range", columns=["amt"], minValue=".5")])
    found = messages(gem, settings, RULES)
    assert found == ["Check 1: amt is a number column; write the bound as a plain number such as 0.5 or 1000, got '.5'"]

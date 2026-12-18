"""RunningTotal: output column names must not collide with input columns or each other."""
import json
from dataclasses import replace

import pytest

OUTPUT_PREFIX = "properties.outputPrefix"


@pytest.fixture
def validate(project):
    from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "RunningTotal")].instance
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})

    def _validate(input_columns, totals, prefix="RunTot_"):
        schema = json.dumps([{"name": n, "dataType": "Integer"} for n in input_columns])
        props = replace(gem.RunningTotalProperties(), schema=schema,
                        runningTotalColumnNames=totals, outputPrefix=prefix)
        component = Component(id="c1", component="RunningTotal", metadata=SqlNodeMetadata(label="RunningTotal"),
                              ports=NodePorts(inputs=[], outputs=[]), properties=props)
        return [d for d in gem.validate(context, component) if d.path == OUTPUT_PREFIX]

    return _validate


def test_output_name_that_exists_in_input_is_an_error(validate):
    errors = validate(["id", "amt", "RunTot_amt"], ["amt"])
    assert len(errors) == 1
    assert "RunTot_amt" in errors[0].message


def test_custom_prefix_avoiding_the_clash_is_fine(validate):
    assert validate(["id", "amt", "RunTot_amt"], ["amt"], prefix="Cum_") == []


def test_clash_is_case_insensitive(validate):
    errors = validate(["id", "amt", "runtot_AMT"], ["amt"])
    assert len(errors) == 1
    assert "RunTot_amt" in errors[0].message


def test_no_clash_is_fine(validate):
    assert validate(["id", "amt"], ["amt"]) == []


def test_two_totals_with_the_same_output_name_is_an_error(validate):
    errors = validate(["amt", "AMT"], ["amt", "AMT"])
    assert len(errors) == 1


def test_unknown_schema_skips_the_input_check(validate):
    assert validate([], ["amt"]) == []


def test_unknown_schema_still_catches_two_totals_with_the_same_name(validate):
    assert len(validate([], ["amt", "AMT"])) == 1

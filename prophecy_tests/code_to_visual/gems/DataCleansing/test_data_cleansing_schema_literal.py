"""DataCleansing reads a schema argument written as a Jinja/Python literal (single-quoted keys), not only as JSON.

The gem writes schema as JSON, but hand-written or AI-written code may pass the same list with single quotes
(`[{'name': 'id', 'dataType': 'Integer'}]`), which dbt runs fine. loadProperties keeps the text as written, and
validate used to json.loads it, failing with "Expecting property name enclosed in double quotes" (QA: Agent_Eval_Tests
transpilation_dynamic 214_alaska_pricing_kpi_sample_v2, Snowflake)."""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")
from prophecy.cb.sql.Component import BasicMacroProperties, Component, MacroParameter, NodePort, NodePorts, \
    SqlNodeMetadata
from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

HERE = os.path.dirname(os.path.abspath(__file__))
GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "DataCleansing.py")

# The schema arguments as they reached the gem in the QA run: the agent's one-line form, and the form the
# code formatter wrote back (one column per line), which gave "line 2 column 5 (char 6)".
SINGLE_LINE = "[{'name': 'CLUSTER_NAME', 'dataType': 'String'}, {'name': 'FLT_NBR', 'dataType': 'Integer'}]"
FORMATTED = "[\n  { 'name': 'CLUSTER_NAME', 'dataType': 'String' }, \n  { 'name': 'FLT_NBR', 'dataType': 'Integer' }\n]"
JSON_FORM = '[{"name": "CLUSTER_NAME", "dataType": "String"}, {"name": "FLT_NBR", "dataType": "Integer"}]'


@pytest.fixture(scope="module")
def gem():
    spec = importlib.util.spec_from_file_location("data_cleansing_schema_literal_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module.DataCleansing()


def validate(gem, schema_text, columns):
    params = [("relation_name", "['AlteryxSelect_102']"), ("schema", schema_text), ("modifyCase", "'keepOriginal'"),
              ("columnNames", str(columns)), ("trimWhiteSpace", "true")]
    loaded = gem.loadProperties(BasicMacroProperties(macroName="DataCleansing", projectName="prophecy_basics",
                                                     parameters=[MacroParameter(n, v) for n, v in params]))
    comp = Component(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="Cleanse_104"),
                     properties=loaded,
                     ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    return gem.validate(context, comp)


def column_errors(diagnostics):
    return [d for d in diagnostics if "component.properties.columnNames" in str(getattr(d, "property", d))
            and "not present in input schema" in str(getattr(d, "message", d))]


@pytest.mark.parametrize("schema_text", [SINGLE_LINE, FORMATTED, JSON_FORM], ids=["single-line", "formatted", "json"])
def test_a_present_column_validates_whatever_the_quotes(gem, schema_text):
    assert column_errors(validate(gem, schema_text, ["CLUSTER_NAME"])) == []


@pytest.mark.parametrize("schema_text", [SINGLE_LINE, FORMATTED, JSON_FORM], ids=["single-line", "formatted", "json"])
def test_a_missing_column_is_still_reported(gem, schema_text):
    assert len(column_errors(validate(gem, schema_text, ["NOT_THERE"]))) == 1


@pytest.mark.parametrize("schema_text", ["not a list", "[{'name': ", "{{ var('cols') }}"])
def test_an_unreadable_schema_skips_the_column_check_instead_of_failing(gem, schema_text):
    assert column_errors(validate(gem, schema_text, ["CLUSTER_NAME"])) == []

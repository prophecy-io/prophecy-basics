"""Pivot.upgradeFrom: every old (native) Pivot shape per warehouse maps to settings the macro writes as the same
native PIVOT the old gem wrote (DuckDB runs both and compares), and each setting the new gem can't express is
refused with its reason. Needs the upgrade API of ComponentBuilderPython 1.8.88; skipped on an older CBP.
"""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")
try:
    from prophecy.cb.sql.MacroBuilderBase import OldGem, UpgradeContext, UpgradeResult
    from prophecy.cb.sql.providerTypes import ProviderTypeEnum
except ImportError:
    pytest.skip("needs ComponentBuilderPython 1.8.88 (upgrade API)", allow_module_level=True)

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render_code  # noqa: E402

GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "Pivot.py")


@pytest.fixture(scope="module")
def gem_module():
    spec = importlib.util.spec_from_file_location("pivot_gem_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def gem(gem_module):
    return gem_module.Pivot()


def context(dialect):
    return UpgradeContext(getattr(ProviderTypeEnum, pc.PROVIDER_OF_DIALECT[dialect]), [pc.port_schema(dialect)])


def upgrade(gem, component, v1, dialect=None):
    return gem.upgradeFrom(OldGem(component, None, v1),
                           context(dialect or pc.DIALECT_OF_COMPONENT.get(component, "databricks")))


@pytest.mark.parametrize("case", pc.V1_CASES, ids=[c["id"] for c in pc.V1_CASES])
def test_upgraded_gem_writes_the_old_sql(gem, case):
    dialect = pc.DIALECT_OF_COMPONENT[case["component"]]
    result = upgrade(gem, case["component"], case["v1"])
    assert result.isOk, result
    props = result.properties
    assert props.output.grandTotals is False and props.output.columnNames is None
    assert [c.valuesMode for c in props.pivotColumns] == ["fixed"]
    sql = render_code(dialect, gem.apply(props))
    assert sql == case["sql"].format(in0="in0")


def test_mapping_details(gem):
    by_id = {c["id"]: c for c in pc.V1_CASES}
    p = upgrade(gem, "DbPivot", by_id["db_two_functions_aliases"]["v1"]).properties
    assert [(v.calculation, v.column.expression.expression, v.alias) for v in p.values] == \
        [("sum", "amount", "total"), ("avg", "amount", None)]
    assert [r.expression.expression for r in p.rows] == ["region"]
    assert p.relation_name == ["in0"] and '"amount"' in p.schema

    p = upgrade(gem, "DbPivot", by_id["db_sum_value_alias"]["v1"]).properties
    assert [(v.expression.expression, v.alias) for v in p.pivotColumns[0].values] == [("Q1", None), ("Q2", "second")]

    p = upgrade(gem, "DbPivot", by_id["db_concat_ws"]["v1"]).properties
    assert p.values[0].calculation == "concat" and p.separator == "|"

    p = upgrade(gem, "DbPivot", by_id["db_legacy_column_groups"]["v1"]).properties
    assert [r.expression.expression for r in p.rows] == ["region"]

    # DuckDB v1 dropped a value's name when it quoted the value: so does the upgrade
    p = upgrade(gem, "DuckDBPivot", by_id["duck_string_flag_drops_alias"]["v1"]).properties
    assert [v.alias for v in p.pivotColumns[0].values] == [None, None]

    p = upgrade(gem, "DuckDBPivot", by_id["duck_quoted_values_string_agg"]["v1"]).properties
    assert [(v.expression.expression, v.alias) for v in p.pivotColumns[0].values] == [("Q1", None), ("Q'4", "q4")]
    assert p.separator == "; "

    p = upgrade(gem, "Pivot", by_id["sf_alias_and_quote"]["v1"]).properties
    assert [r.expression.expression for r in p.rows] == ["*"]
    assert (p.values[0].calculation, p.values[0].alias) == ("max", "top")
    assert [v.expression.expression for v in p.pivotColumns[0].values] == ["Q1", "Q'4"]


@pytest.mark.parametrize("aggregate,expected", [
    ("SUM(amount)", ("sum", "amount", None)),
    ("avg( amount )", ("avg", "amount", None)),
    ("COUNT(DISTINCT product)", ("distinct", "product", None)),
    ("LISTAGG(product, ' | ')", ("concat", "product", None)),
    ("MEDIAN(amount)", ("custom", "amount", "MEDIAN(amount)")),
    ("STDDEV(in0.amount)", ("stddev", "in0.amount", None)),
])
def test_snowflake_aggregates(gem, aggregate, expected):
    v1 = {"aggregateExpression": pc.e(aggregate), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e("'Q1'")], "expressions": []}
    result = upgrade(gem, "Pivot", v1)
    assert result.isOk, result
    v = result.properties.values[0]
    assert (v.calculation, v.column.expression.expression,
            v.expression.expression.expression if v.expression else None) == expected
    if expected[0] == "concat":
        assert result.properties.separator == " | "


@pytest.mark.parametrize("function,calc", [("SUM", "sum"), ("AVG", "avg"), ("MIN", "min"), ("MAX", "max"),
                                           ("COUNT", "count"), ("STDDEV", "stddev"), ("VARIANCE", "variance"),
                                           ("FIRST", "first"), ("LAST", "last"), ("CONCAT_WS", "concat"),
                                           ("PERCENTILE_APPROX", "custom")])
def test_databricks_functions(gem, function, calc):
    v1 = {"aggregateFunctions": [pc.e(function)], "valueColumn": pc.e("amount"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e("Q1")], "groupAliases": [pc.e("region")]}
    v = upgrade(gem, "DbPivot", v1).properties.values[0]
    assert v.calculation == calc
    if calc == "custom":
        assert v.expression.expression.expression == "PERCENTILE_APPROX(amount)"


@pytest.mark.parametrize("component", ["BQPivot", "DuckDBPivot"])
def test_string_agg_is_concat_outside_databricks(gem, component):
    v1 = {"aggregateFunctions": [pc.e("STRING_AGG"), pc.e("FIRST")], "valueColumn": pc.e("product"),
          "pivotColumn": pc.e("quarter"), "pivotColumnValues": [pc.e("'Q1'")], "groupAliases": [pc.e("region")]}
    values = upgrade(gem, component, v1).properties.values
    # FIRST is a Databricks function: elsewhere it stays as written
    assert [v.calculation for v in values] == ["concat", "custom"]


@pytest.mark.parametrize("code,raw", [("'Q1'", "Q1"), ("'it''s'", "it's"), ("'a\\\\b'", "a\\b"), ("\"Q1\"", "Q1"),
                                      ("Q1", "Q1"), ("New York", "New York"), ("2024", "2024")])
def test_databricks_values_are_raw(gem, code, raw):
    v1 = {"aggregateFunctions": [pc.e("SUM")], "valueColumn": pc.e("amount"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e(code)], "groupAliases": [pc.e("region")]}
    assert upgrade(gem, "DbPivot", v1).properties.pivotColumns[0].values[0].expression.expression == raw


@pytest.mark.parametrize("case", pc.V1_REFUSALS, ids=[c["id"] for c in pc.V1_REFUSALS])
def test_refusals(gem, case):
    result = upgrade(gem, case["component"], case["v1"])
    assert not result.isOk
    assert result.code == case["code"], result
    assert result.settings == case["settings"]
    assert result.message


def test_spec_version_2_is_copied(gem):
    v2 = {"rows": [pc.e("region")],
          "pivotColumns": [{"column": pc.e("quarter"), "valuesMode": "all", "values": []}],
          "values": [{"calculation": "pctRow", "column": pc.e("amount"), "alias": "share"}],
          "filters": [{"column": pc.e("year"), "values": ["2024"]}],
          "separator": " | ",
          "output": {"grandTotals": True, "columnNames": "calc_value", "emptyCells": "zero"},
          "inputAlias": "in0", "allowSelection": True, "specVersion": 2}
    result = upgrade(gem, "BQPivot", v2)
    assert result.isOk, result
    p = result.properties
    assert p.pivotColumns[0].valuesMode == "all"
    assert (p.values[0].calculation, p.values[0].alias) == ("pctRow", "share")
    assert p.filters[0].values == ["2024"] and p.separator == " | "
    assert (p.output.grandTotals, p.output.columnNames, p.output.emptyCells) == (True, "calc_value", "zero")


def test_sandbox_entry_point_encodes_the_properties(gem):
    """The backend's sandbox call: properties come back encoded, with _oldMacroProperties."""
    import json
    from prophecy.cb.sql.MacroBuilderBase import upgrade_from
    case = pc.V1_CASES[0]
    out = json.loads(upgrade_from(gem, {"component": case["component"], "componentInfo": None,
                                        "properties": case["v1"]},
                                  {"dialect": "Databricks", "inputSchemas": [pc.port_schema("databricks")]}))
    assert out["status"] == "ok", out
    assert "_oldMacroProperties" in json.dumps(out["properties"])
    refused = json.loads(upgrade_from(gem, {"component": "Pivot", "properties": pc.V1_REFUSALS[0]["v1"]},
                                      {"dialect": "Snowflake"}))
    assert refused["status"] == "refused" and refused["refusal"]["settings"] == ["expressions"]


@pytest.mark.parametrize("case", [c for c in pc.V1_CASES if c["component"] == "DuckDBPivot"] +
                         [c for c in pc.V1_CASES if c["component"] == "DbPivot" and c["id"] != "db_concat_ws"],
                         ids=lambda c: c["id"])
def test_duckdb_output_unchanged(gem, case):
    """The old gem's SQL and the upgraded gem's SQL give the same columns and rows (run on DuckDB; the Databricks
    shapes run there too where DuckDB has the function)."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE sales AS " + pc.sales_sql("duckdb"))
    v1_sql = case["sql"].format(in0="in0")
    result = upgrade(gem, case["component"], case["v1"], dialect="duckdb")
    assert result.isOk, result
    new_sql = render_code("duckdb", gem.apply(result.properties))

    def run(sql):
        cur = con.execute("WITH in0 AS (SELECT * FROM sales) " + sql)
        return [c[0] for c in cur.description], sorted(map(repr, cur.fetchall()))

    assert run(new_sql) == run(v1_sql)


def test_planner_relations_are_written_unquoted_and_queried(gem, gem_module):
    """The planner sets _inputRelations to one Jinja expression (or None) per input port; apply() writes them
    unquoted so dbt renders the ref, the macro's All values query reads it, and a reopened gem starts with []."""
    import dataclasses
    duckdb = pytest.importorskip("duckdb")
    form = next(f for f in pc.FORMS if f["id"] == "all_values")
    props = gem._properties_from({k: form[k] for k in ("rows", "pivotColumns", "values", "filters", "separator",
                                                       "output")},
                                 relation_name=["in0"], schema=__import__("json").dumps(pc.schema("duckdb")))
    props = dataclasses.replace(props, _inputRelations=["ref('pipeline__r1')", None])
    code = gem.apply(props)
    assert code.endswith(", [ref('pipeline__r1'), none]) }}"), code

    con = duckdb.connect()
    con.execute("CREATE TABLE pipeline__r1 AS " + pc.sales_sql("duckdb"))
    queried = []

    def run_query(sql):
        queried.append(sql)
        return con.execute(sql).fetchall()

    sql = render_code("duckdb", code, run_query=run_query, extra={"ref": lambda name: name})
    assert "FROM pipeline__r1 AS in0" in queried[0]
    cur = con.execute("WITH in0 AS (SELECT * FROM pipeline__r1) " + sql)
    assert [c[0] for c in cur.description] == ["region", "Q'4", "Q1", "Q2", "Q3", "Q\\6", 'say "hi"']

    from prophecy.cb.sql.Component import BasicMacroProperties
    unloaded = gem.unloadProperties(props)
    assert dict((p.name, p.value) for p in unloaded.parameters)["inputRelations"] == "[ref('pipeline__r1'), none]"
    # the unplanner strips the list back to []
    params = [p if p.name != "inputRelations" else type(p)(p.name, "[]") for p in unloaded.parameters]
    reopened = gem.loadProperties(BasicMacroProperties(macroName="Pivot", projectName="prophecy_basics",
                                                       parameters=params))
    assert reopened._inputRelations == [] and reopened.pivotColumns == props.pivotColumns


def test_validate_refuses_jinja_in_expressions(gem, gem_module, monkeypatch):
    """The macro writes expressions as the strings it receives: dbt doesn't render {{ var(...) }} inside them."""
    import types
    # only the Pivot rules: MacroSpec's own checks need the project's macro map
    monkeypatch.setattr(gem_module.MacroSpec, "validate", lambda self, context, component: [])
    form = next(f for f in pc.FORMS if f["id"] == "names_filters_calcs")
    props = gem._properties_from({**form, "rows": [pc.x("{{ var('r') }}")],
                                  "pivotColumns": [pc.fixed("{{ var('pc') }}", "Q1")]})
    paths = [d.path for d in gem.validate(None, types.SimpleNamespace(properties=props))]
    assert "properties.rows[0]" in paths and "properties.pivotColumns[0].column" in paths
    clean = gem._properties_from(form)
    assert gem.validate(None, types.SimpleNamespace(properties=clean)) == []

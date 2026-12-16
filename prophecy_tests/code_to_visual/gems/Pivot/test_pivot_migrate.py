"""Pivot.migrateUp: every old (native) Pivot shape per warehouse maps to settings the macro writes as the same
native PIVOT the old gem wrote (DuckDB runs both and compares), and each setting the new gem can't express is
refused with its reason. Needs the migrate API of ComponentBuilderPython 1.8.88; skipped on an older CBP.
"""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")
try:
    from prophecy.cb.sql.MacroBuilderBase import MigrateContext, OldGem
    from prophecy.cb.sql.providerTypes import ProviderTypeEnum
except ImportError:
    pytest.skip("needs ComponentBuilderPython 1.8.88 (migrate API)", allow_module_level=True)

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
    return MigrateContext(getattr(ProviderTypeEnum, pc.PROVIDER_OF_DIALECT[dialect]), [pc.port_schema(dialect)])


def migrate_up(gem, component, v1, dialect=None, schemas=None):
    dialect = dialect or pc.DIALECT_OF_COMPONENT.get(component, "databricks")
    if schemas is None:
        return gem.migrateUp(OldGem(component, None, v1), context(dialect))
    return gem.migrateUp(OldGem(component, None, v1),
                         MigrateContext(getattr(ProviderTypeEnum, pc.PROVIDER_OF_DIALECT[dialect]), schemas))


@pytest.mark.parametrize("case", pc.V1_CASES, ids=[c["id"] for c in pc.V1_CASES])
def test_upgraded_gem_writes_the_old_sql(gem, case):
    dialect = pc.DIALECT_OF_COMPONENT[case["component"]]
    result = migrate_up(gem, case["component"], case["v1"], schemas=[pc.case_port_schema(case, dialect)])
    assert result.isOk, result
    props = result.properties
    assert props.output.grandTotals is False and props.output.columnNames is None
    assert [c.valuesMode for c in props.columns] == ["fixed"]
    sql = render_code(dialect, gem.apply(props))
    assert sql == case.get("upgraded_sql", case["sql"]).format(in0="in0")


def test_mapping_details(gem):
    by_id = {c["id"]: c for c in pc.V1_CASES}
    p = migrate_up(gem, "DbPivot", by_id["db_two_functions_aliases"]["v1"]).properties
    assert [(v.calculation, v.column.expression.expression, v.alias) for v in p.values] == \
        [("sum", "amount", "total"), ("avg", "amount", None)]
    assert [r.expression.expression for r in p.rows] == ["region"]
    assert p.relation_name == ["in0"] and '"amount"' in p.schema

    p = migrate_up(gem, "DbPivot", by_id["db_sum_value_alias"]["v1"]).properties
    assert [(v.expression.expression, v.alias) for v in p.columns[0].values] == [("Q1", None), ("Q2", "second")]

    p = migrate_up(gem, "DbPivot", by_id["db_concat_ws"]["v1"]).properties
    assert p.values[0].calculation == "concat" and p.separator == "|"

    p = migrate_up(gem, "DbPivot", by_id["db_legacy_column_groups"]["v1"]).properties
    assert [r.expression.expression for r in p.rows] == ["region"]

    # DuckDB v1 dropped a value's name when it quoted the value: so does the upgrade
    p = migrate_up(gem, "DuckDBPivot", by_id["duck_string_flag_drops_alias"]["v1"]).properties
    assert [v.alias for v in p.columns[0].values] == [None, None]

    p = migrate_up(gem, "DuckDBPivot", by_id["duck_quoted_values_string_agg"]["v1"]).properties
    assert [(v.expression.expression, v.alias) for v in p.columns[0].values] == [("Q1", None), ("Q'4", "q4")]
    assert p.separator == "; "

    p = migrate_up(gem, "Pivot", by_id["sf_alias_and_quote"]["v1"]).properties
    assert [r.expression.expression for r in p.rows] == ["*"]
    assert (p.values[0].calculation, p.values[0].alias) == ("max", "top")
    assert [v.expression.expression for v in p.columns[0].values] == ["Q1", "Q'4"]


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
    result = migrate_up(gem, "Pivot", v1)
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
    v = migrate_up(gem, "DbPivot", v1).properties.values[0]
    assert v.calculation == calc
    if calc == "custom":
        assert v.expression.expression.expression == "PERCENTILE_APPROX(amount)"


@pytest.mark.parametrize("component", ["BQPivot", "DuckDBPivot"])
def test_string_agg_is_concat_outside_databricks(gem, component):
    v1 = {"aggregateFunctions": [pc.e("STRING_AGG"), pc.e("FIRST")], "valueColumn": pc.e("product"),
          "pivotColumn": pc.e("quarter"), "pivotColumnValues": [pc.e("'Q1'")], "groupAliases": [pc.e("region")]}
    values = migrate_up(gem, component, v1).properties.values
    # FIRST is a Databricks function: elsewhere it stays as written
    assert [v.calculation for v in values] == ["concat", "custom"]


@pytest.mark.parametrize("code,raw", [
    ("'Q1'", "Q1"), (r"'it\'s'", "it's"), (r"'a\\b'", "a\\b"), ('"Q1"', "Q1"), (r"'a\tb'", "a\tb"),
    (r'"say \"hi\""', 'say "hi"'), ("Q1", "Q1"), ("New York", "New York"), (r"a\nb", "a\nb"), ("2024", "2024")])
def test_databricks_values_are_raw(gem, code, raw):
    """Values as Spark reads the literal v1 wrote (the value as written, or '<value>'), with \\' \\" \\\\ \\n \\t \\r."""
    v1 = {"aggregateFunctions": [pc.e("SUM")], "valueColumn": pc.e("amount"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e(code)], "groupAliases": [pc.e("region")]}
    result = migrate_up(gem, "DbPivot", v1)
    assert result.isOk, result
    assert result.properties.columns[0].values[0].expression.expression == raw


@pytest.mark.parametrize("code", ["'it''s'", '"a""b"', r"Q\6", r"'a\qb'", "it's", "'a' 'b'", "Q\\"])
def test_databricks_values_spark_reads_otherwise_are_refused(gem, code):
    """Spark joins 'a''b' into ab, reads \\6 as 6 and \\q as q: what the upgrade can't reproduce exactly is refused."""
    v1 = {"aggregateFunctions": [pc.e("SUM")], "valueColumn": pc.e("amount"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e(code)], "groupAliases": [pc.e("region")]}
    result = migrate_up(gem, "DbPivot", v1)
    assert not result.isOk and result.code == "unsupportedSetting" and result.settings == ["pivotColumnValues"], result


@pytest.mark.parametrize("component,code,separator", [
    ("DbPivot", r"'\t'", "\t"), ("DbPivot", '"|"', "|"), ("DbPivot", r"'\''", "'"), ("DbPivot", "''", ""),
    ("BQPivot", r"'\n'", "\n"), ("DuckDBPivot", r"'a\b'", "a\\b"), ("DuckDBPivot", "''''", "'")])
def test_separator_as_the_warehouse_read_it(gem, component, code, separator):
    fn = "CONCAT_WS" if component == "DbPivot" else "STRING_AGG"
    v1 = {"aggregateFunctions": [pc.e(fn)], "valueColumn": pc.e("product"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e("'Q1'")], "groupAliases": [pc.e("region")], "separator": pc.e(code)}
    result = migrate_up(gem, component, v1)
    assert result.isOk, result
    assert result.properties.separator == separator


def test_snowflake_listagg_separator_escapes(gem):
    v1 = {"aggregateExpression": pc.e(r"LISTAGG(product, '\t')"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e("'Q1'")], "expressions": []}
    assert migrate_up(gem, "Pivot", v1).properties.separator == "\t"


@pytest.mark.parametrize("component,code", [("DbPivot", "concat_ws"), ("BQPivot", "string_agg")])
def test_lower_case_concat_functions_stay_as_written(gem, component, code):
    """v1 Databricks / BigQuery wrote CONCAT_WS / STRING_AGG specially only in capitals; otherwise FUNC(column)."""
    v1 = {"aggregateFunctions": [pc.e(code)], "valueColumn": pc.e("product"), "pivotColumn": pc.e("quarter"),
          "pivotColumnValues": [pc.e("'Q1'")], "groupAliases": [pc.e("region")]}
    v = migrate_up(gem, component, v1).properties.values[0]
    assert (v.calculation, v.expression.expression.expression) == ("custom", f"{code}(product)")


@pytest.mark.parametrize("component,identifier,quoted", [
    ("DbPivot", "amount", "amount"), ("DbPivot", "order", "`order`"), ("DbPivot", "ORDER", "`ORDER`"),
    ("DbPivot", "int", "`int`"), ("DbPivot", "Sales Amount", "`Sales Amount`"),
    ("DbPivot", "`Sales Amount`", "`Sales Amount`"), ("DbPivot", "a`b", "`a``b`"),
    ("DbPivot", "in0.amount", "`in0.amount`"), ("DbPivot", "ordered", "ordered"), ("DbPivot", "café", "`café`"),
    ("BQPivot", "Sales Amount", "`Sales Amount`"), ("DuckDBPivot", "order", '"order"'),
    ("DuckDBPivot", "Sales Amount", '"Sales Amount"'), ("DuckDBPivot", '"x"', '"x"')])
def test_value_and_pivot_columns_quoted_as_v1(gem, component, identifier, quoted):
    """v1 wrote its value and pivot columns with quoteKeywordIdentifierUnlessConfig (FabricSpec), qualified names
    included (in0.amount became `in0.amount`)."""
    v1 = {"aggregateFunctions": [pc.e("SUM")], "valueColumn": pc.e(identifier), "pivotColumn": pc.e(identifier),
          "pivotColumnValues": [pc.e("'Q1'")], "groupAliases": [pc.e("region")]}
    result = migrate_up(gem, component, v1)
    assert result.isOk, result
    p = result.properties
    assert p.values[0].column.expression.expression == quoted
    assert p.columns[0].column.expression.expression == quoted


def test_names_are_kept_as_names(gem):
    """v1 quoted a calculation's and a Rows field's name with quoteKeywordIdentifier; the new gem keeps the name and
    the macro quotes it the same way."""
    v1 = {"aggregateFunctions": [pc.e("SUM", "order"), pc.e("MAX", "`top`"), pc.e("MIN", "low one")],
          "valueColumn": pc.e("amount"), "pivotColumn": pc.e("quarter"), "pivotColumnValues": [pc.e("'Q1'")],
          "groupAliases": [pc.e("region", "for")]}
    p = migrate_up(gem, "DbPivot", v1).properties
    assert [v.alias for v in p.values] == ["order", "top", "low one"]
    assert p.rows[0].alias == "for"
    sql = render_code("databricks", gem.apply(p))
    assert "SUM(amount) AS `order`, MAX(amount) AS top, MIN(amount) AS `low one`" in sql
    assert "region AS `for`" in sql


def test_no_schema_keeps_text_values_text(gem):
    """Without the input's types the macro would write the text '2023' as 2023: refused rather than changed. Values
    that read the same either way upgrade."""
    year = {"aggregateFunctions": [pc.e("SUM")], "valueColumn": pc.e("amount"), "pivotColumn": pc.e("year"),
            "pivotColumnValues": [pc.e("2023")], "groupAliases": [pc.e("region")]}
    for component, v1 in [("DbPivot", year),
                          ("DuckDBPivot", {**year, "pivotColumnValues": [pc.e("'2023'")]}),
                          ("Pivot", {"aggregateExpression": pc.e("SUM(amount)"), "pivotColumn": pc.e("year"),
                                     "pivotColumnValues": [pc.e("'true'")]})]:
        result = migrate_up(gem, component, v1, schemas=[])
        assert not result.isOk and result.settings == ["pivotColumnValues"], (component, result)
    for component, v1 in [("DbPivot", {**year, "pivotColumnValues": [pc.e("Q1")]}),
                          ("DbPivot", {**year, "isPivotColumnString": False}),
                          ("Pivot", {"aggregateExpression": pc.e("SUM(amount)"), "pivotColumn": pc.e("year"),
                                     "pivotColumnValues": [pc.e("2023"), pc.e("'Q1'")]})]:
        result = migrate_up(gem, component, v1, schemas=[])
        assert result.isOk, (component, result)
        assert result.properties.schema == ""
    # with the types known, the column's type wins outside Snowflake (the warehouse compares them alike)
    assert migrate_up(gem, "DbPivot", year).isOk


@pytest.mark.parametrize("case", pc.V1_REFUSALS, ids=[c["id"] for c in pc.V1_REFUSALS])
def test_refusals(gem, case):
    result = migrate_up(gem, case["component"], case["v1"])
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
    result = migrate_up(gem, "BQPivot", v2)
    assert result.isOk, result
    p = result.properties
    assert p.columns[0].valuesMode == "all"
    assert (p.values[0].calculation, p.values[0].alias) == ("pctRow", "share")
    assert p.filters[0].values == ["2024"] and p.separator == " | "
    assert (p.output.grandTotals, p.output.columnNames, p.output.emptyCells) == (True, "calc_value", "zero")


def test_sandbox_entry_point_encodes_the_properties(gem):
    """The backend's sandbox call: properties come back encoded, with _oldMacroProperties."""
    import json
    from prophecy.cb.sql.MacroBuilderBase import full_migrate
    case = pc.V1_CASES[0]
    out = full_migrate(gem, "up", {"component": case["component"], "componentInfo": None, "properties": case["v1"]},
                       None, {"dialect": "Databricks", "inputSchemas": [pc.port_schema("databricks")]})
    assert out["status"] == "ok", out
    assert out["gem"]["component"] == "Pivot"
    assert out["gem"]["componentInfo"] == {"projectName": "prophecy_basics", "name": "Pivot"}
    assert "_oldMacroProperties" in json.dumps(out["gem"]["properties"])
    json.dumps(out)
    refused = full_migrate(gem, "up", {"component": "Pivot", "properties": pc.V1_REFUSALS[0]["v1"]}, None,
                           {"dialect": "Snowflake"})
    assert refused["status"] == "refused" and refused["refusal"]["settings"] == ["expressions"]


@pytest.mark.parametrize("case", [c for c in pc.V1_CASES if c["component"] == "DuckDBPivot" and "input" not in c] +
                         [c for c in pc.V1_CASES if c["component"] == "DbPivot" and c["id"] != "db_concat_ws"
                          and "input" not in c],
                         ids=lambda c: c["id"])
def test_duckdb_output_unchanged(gem, case):
    """The old gem's SQL and the upgraded gem's SQL give the same columns and rows (run on DuckDB; the Databricks
    shapes run there too where DuckDB has the function)."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE sales AS " + pc.sales_sql("duckdb"))
    v1_sql = case["sql"].format(in0="in0")
    result = migrate_up(gem, case["component"], case["v1"], dialect="duckdb")
    assert result.isOk, result
    new_sql = render_code("duckdb", gem.apply(result.properties))

    def run(sql):
        cur = con.execute("WITH in0 AS (SELECT * FROM sales) " + sql)
        return [c[0] for c in cur.description], sorted(map(repr, cur.fetchall()))

    assert run(new_sql) == run(v1_sql)


@pytest.mark.parametrize("case", [c for c in pc.V1_CASES if c["component"] == "DuckDBPivot" and "input" in c],
                         ids=lambda c: c["id"])
def test_duckdb_names_output_unchanged(gem, case):
    """Keyword and spaced names, which v1 quoted: the same columns and rows on DuckDB."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE sales AS " + pc.sales_sql("duckdb"))
    result = migrate_up(gem, case["component"], case["v1"], schemas=[pc.case_port_schema(case, "duckdb")])
    assert result.isOk, result
    new_sql = render_code("duckdb", gem.apply(result.properties))

    def run(sql):
        cur = con.execute(f"WITH in0 AS ({pc.case_input(case, 'sales')}) " + sql)
        return [c[0] for c in cur.description], sorted(map(repr, cur.fetchall()))

    assert run(new_sql) == run(case["sql"].format(in0="in0"))


def test_planner_relations_are_written_unquoted_and_queried(gem, gem_module):
    """The planner sets _inputRelations to one Jinja expression (or None) per input port; apply() writes them
    unquoted so dbt renders the ref, the macro's All values query reads it, and a reopened gem starts with []."""
    import dataclasses
    duckdb = pytest.importorskip("duckdb")
    form = next(f for f in pc.FORMS if f["id"] == "all_values")
    props = gem._properties_from({k: form[k] for k in ("rows", "columns", "values", "filters", "separator",
                                                       "output")},
                                 relation_name=["in0"], schema=__import__("json").dumps(pc.schema("duckdb")))
    props = dataclasses.replace(props, _inputRelations=["ref('pipeline__r1')", None])
    code = gem.apply(props)
    assert code.startswith("{{ prophecy_basics.Pivot(relation_name=['in0'], schema="), code
    assert code.endswith("'emptyValue': ''}, input_relations=[ref('pipeline__r1'), none]) }}"), code
    # nothing split: the keyword is left out
    unsplit = gem.apply(dataclasses.replace(props, _inputRelations=[]))
    assert "input_relations" not in unsplit and unsplit.endswith("'emptyValue': ''}) }}"), unsplit
    assert "input_relations" not in gem.apply(dataclasses.replace(props, _inputRelations=None))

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
    assert dict((p.name, p.value) for p in unloaded.parameters)["input_relations"] == "[ref('pipeline__r1'), none]"
    assert "input_relations" not in [p.name for p in gem.unloadProperties(dataclasses.replace(props,
                                                                                              _inputRelations=[])).parameters]
    # a reopened gem starts without the planner's relations, whether the call kept the keyword, had it stripped to
    # [] by the unplanner, or never had it
    with_kw = list(unloaded.parameters)
    stripped = [p if p.name != "input_relations" else type(p)(p.name, "[]") for p in unloaded.parameters]
    without = [p for p in unloaded.parameters if p.name != "input_relations"]
    for params in (with_kw, stripped, without):
        reopened = gem.loadProperties(BasicMacroProperties(macroName="Pivot", projectName="prophecy_basics",
                                                           parameters=params))
        assert reopened._inputRelations == [] and reopened.columns == props.columns

    # the macro takes the keyword and still runs without it (falls back to the gem's input as written)
    no_kw = render_code("duckdb", unsplit, run_query=lambda q: con.execute(
        q.replace("FROM in0", "FROM pipeline__r1 AS in0")).fetchall())
    cur = con.execute("WITH in0 AS (SELECT * FROM pipeline__r1) " + no_kw)
    assert [c[0] for c in cur.description] == ["region", "Q'4", "Q1", "Q2", "Q3", "Q\\6", 'say "hi"']


def test_validate_refuses_jinja_in_expressions(gem, gem_module, monkeypatch):
    """The macro writes expressions as the strings it receives: dbt doesn't render {{ var(...) }} inside them."""
    import types
    # only the Pivot rules: MacroSpec's own checks need the project's macro map
    monkeypatch.setattr(gem_module.MacroSpec, "validate", lambda self, context, component: [])
    form = next(f for f in pc.FORMS if f["id"] == "names_filters_calcs")
    props = gem._properties_from({**form, "rows": [pc.x("{{ var('r') }}")],
                                  "columns": [pc.fixed("{{ var('pc') }}", "Q1")]})
    paths = [d.path for d in gem.validate(None, types.SimpleNamespace(properties=props))]
    assert "properties.rows[0]" in paths and "properties.columns[0].column" in paths
    clean = gem._properties_from(form)
    assert gem.validate(None, types.SimpleNamespace(properties=clean)) == []


ORDERS_SQL = ("SELECT * FROM (VALUES (1, 'completed', 10.5), (2, 'completed', 4.5), (3, 'pending', 7.0), "
              "(4, 'cancelled', 1.0)) AS t(order_id, status, order_amount)")
ORDERS_PORT_SCHEMA = __import__("json").dumps({"fields": [
    {"name": "order_id", "dataType": {"type": "integer"}},
    {"name": "status", "dataType": {"type": "string"}},
    {"name": "order_amount", "dataType": {"type": "double"}}]})


@pytest.mark.parametrize("slug, upstream_cte", [
    # Filter has two outputs (out, reject): the planner ends its model and the next model reads its `out` port as the
    # CTE filter_1_out; Prophecy sets the migrated gem's slug to that name (gem/migrate runs updateInputPortSlug)
    ("filter_1_out", "filter_1_out"),
    # a single-output upstream in the same model: slug in0, the relation is the upstream gem's label
    ("in0", "filter_1"),
], ids=["multi_output_upstream", "same_model_upstream"])
def test_migrated_duckdb_pivot_fed_by_a_gem_runs_on_duckdb(gem, slug, upstream_cte):
    """Regression (pipeline seed_1 -> filter_1 -> pivot_ex): a configured v1 DuckDBPivot fed
    by another gem is migrated, Prophecy runs the gem's updateInputPortSlug and onChange with the graph that holds it,
    and the resulting macro call runs on DuckDB in the model the pipeline builds, with the v1 gem's columns and rows.
    Before the fix relation_name came out [''] (`FROM )`), then ['filter_1'] where the model's CTE is filter_1_out."""
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph
    duckdb = pytest.importorskip("duckdb")

    v1 = {"aggregateFunctions": [pc.e("SUM")], "valueColumn": pc.e("order_amount"), "pivotColumn": pc.e("status"),
          "pivotColumnValues": [pc.e("completed")], "groupAliases": [], "isPivotColumnString": True,
          "inputAlias": "in0"}
    v1_sql = "SELECT * FROM (SELECT status, order_amount FROM {in0}) PIVOT (SUM(order_amount) FOR status IN ('completed'))"
    result = gem.migrateUp(OldGem("DuckDBPivot", None, v1),
                           MigrateContext(ProviderTypeEnum.ProphecyManaged, [__import__("json").loads(ORDERS_PORT_SCHEMA)]))
    assert result.isOk, result
    assert result.properties.relation_name and all(r for r in result.properties.relation_name)

    migrated = Component(id="pivot_ex", component="Pivot", metadata=SqlNodeMetadata(label="pivot_ex"),
                         ports=NodePorts(inputs=[NodePort(id="pin", slug=slug, schema=ORDERS_PORT_SCHEMA)],
                                         outputs=[NodePort(id="pout", slug="out")]),
                         properties=result.properties)
    context = SqlContext(graph=SqlGraph(nodes={"filter_1": SqlNodeMetadata(label="filter_1")},
                                        connections=[NodeConnection(id="c1", source="filter_1", sourcePort="out",
                                                                    target="pivot_ex", targetPort="pin")]),
                         projectName="p", projectMacros=[], dependencyProjectMacros={})
    migrated = gem.updateInputPortSlug(migrated, context)
    props = gem.onChange(context, migrated, migrated).properties
    assert props.relation_name == [upstream_cte]

    con = duckdb.connect()
    con.execute("CREATE TABLE pipeline__filter_1_out AS SELECT * FROM (" + ORDERS_SQL + ") WHERE order_amount > 2")
    model = "WITH {cte} AS (SELECT * FROM pipeline__filter_1_out), pivot_ex AS ({sql}) SELECT * FROM pivot_ex"

    def run(sql):
        cur = con.execute(model.format(cte=upstream_cte, sql=sql))
        return [c[0] for c in cur.description], sorted(map(repr, cur.fetchall()))

    new_sql = render_code("duckdb", gem.apply(props))
    assert run(new_sql) == run(v1_sql.format(in0=upstream_cte))
    assert run(new_sql)[0] == ["completed"]


def test_columns_is_the_property_and_argument_name(gem, gem_module):
    """Columns fields are `columns` (as in the UI): the macro argument, the split rule's path and the dialog's binding.
    A call or a gem saved with the earlier `pivotColumns` still reads back."""
    import json
    from prophecy.cb.sql.Component import BasicMacroProperties
    form = next(f for f in pc.FORMS if f["id"] == "all_values")
    props = gem._properties_from(form, relation_name=["in0"])
    code = gem.apply(props)
    assert ", columns=[{" in code and "pivotColumns" not in code, code
    params = gem.unloadProperties(props).parameters
    assert "columns" in [p.name for p in params] and "pivotColumns" not in [p.name for p in params]
    old = [type(p)("pivotColumns" if p.name == "columns" else p.name, p.value) for p in params]
    reopened = gem.loadProperties(BasicMacroProperties(macroName="Pivot", projectName="prophecy_basics",
                                                       parameters=old))
    assert reopened.columns == props.columns
    assert "columns[*].valuesMode" in json.dumps(type(gem).materializedInputPorts.to_json())
    if gem_module.PivotBuilder is None:  # the dialog needs ComponentBuilderPython 1.8.88.dev4
        return
    dialog = json.dumps(gem.dialog().json())
    assert '"pivotColumns": "${component.properties.columns}"' in dialog

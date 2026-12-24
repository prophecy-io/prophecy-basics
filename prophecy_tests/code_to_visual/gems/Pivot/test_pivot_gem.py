"""Pivot gem (gems/Pivot.py): the planner's input relations, validate, a Pivot upgraded from a native Pivot fed by
another gem, the `columns` property name and migrateFrom (the native Pivot kinds it replaces). Needs
ComponentBuilderPython 1.8.88 (the rules API); skipped on an older CBP.
"""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")
try:
    from prophecy.cb.sql.MacroBuilderBase import InputPortRule, PropertyRule  # noqa: F401  (the rules API)
except ImportError:
    pytest.skip("needs ComponentBuilderPython 1.8.88 (rules API)", allow_module_level=True)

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


def test_replaces_the_native_pivots(gem):
    """Pivot replaces the four native Pivot kinds through migrateFrom; it has no per-version hooks of its own."""
    assert gem.replaces == ["Pivot", "DbPivot", "BQPivot", "DuckDBPivot"]
    for name in ("migrateUp", "migrateDown"):
        assert name not in type(gem).__dict__, name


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
def test_migrated_duckdb_pivot_fed_by_a_gem_runs_on_duckdb(gem, gem_module, slug, upstream_cte):
    """Regression (pipeline seed_1 -> filter_1 -> pivot_ex): a Pivot upgraded from a configured v1 DuckDBPivot fed
    by another gem (SUM(order_amount) FOR status IN ('completed'), no Rows, no grand totals, native names), Prophecy
    runs the gem's updateInputPortSlug and onChange with the graph that holds it, and the resulting macro call runs on
    DuckDB in the model the pipeline builds, with the v1 gem's columns and rows.
    Before the fix relation_name came out [''] (`FROM )`), then ['filter_1'] where the model's CTE is filter_1_out."""
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph
    duckdb = pytest.importorskip("duckdb")

    m = gem_module
    v1_sql = "SELECT * FROM (SELECT status, order_amount FROM {in0}) PIVOT (SUM(order_amount) FOR status IN ('completed'))"
    upgraded = m.Pivot.PivotProperties(
        relation_name=["in0"],
        schema=__import__("json").dumps([{"name": "order_id", "dataType": "integer"},
                                         {"name": "status", "dataType": "string"},
                                         {"name": "order_amount", "dataType": "double"}]),
        rows=[],
        columns=[m.PivotColumn(column=m.PExpr(expression=m.ExprText("status")), valuesMode="fixed",
                               values=[m.PExpr(expression=m.ExprText("completed"))])],
        values=[m.PivotValue(calculation="sum", column=m.PExpr(expression=m.ExprText("order_amount")))],
        filters=[], separator=", ", output=m.PivotOutput(grandTotals=False, nativeNames=True))

    migrated = Component(id="pivot_ex", component="Pivot", metadata=SqlNodeMetadata(label="pivot_ex"),
                         ports=NodePorts(inputs=[NodePort(id="pin", slug=slug, schema=ORDERS_PORT_SCHEMA)],
                                         outputs=[NodePort(id="pout", slug="out")]),
                         properties=upgraded)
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


# ---------------------------------------------------------------------------------------------- migrateFrom

with open(os.path.join(HERE, "migrate_from_cases.json"), encoding="utf-8") as _f:
    MIGRATE_FROM_CASES = __import__("json").load(_f)


def _e(text, alias=None):
    return {"expression": {"expression": text, "_row_id": None}, "alias": alias, "description": None, "_row_id": None}


def _refusal(gem_module, component, properties, fields=()):
    with pytest.raises(gem_module.MigrationRefused) as refused:
        gem_module.Pivot().migrateFrom(component, properties, [list(f) for f in fields])
    return refused.value


def test_the_golden_cases_are_there():
    assert len(MIGRATE_FROM_CASES) > 150


@pytest.mark.parametrize("case", MIGRATE_FROM_CASES, ids=[c["id"] for c in MIGRATE_FROM_CASES])
def test_migrate_from_golden_case(gem, gem_module, case):
    """Each case: an old gem's kind, saved properties and input columns, and the new gem's properties or the refusal.
    Recorded from the first mapping (Python, then the backend's NativeGemReplacements); the mapping must not drift."""
    if "expected" in case:
        result = gem.migrateFrom(case["component"], case["properties"], case["fields"])
        assert result == {"properties": case["expected"], "gemVersion": 1}
    else:
        refused = _refusal(gem_module, case["component"], case["properties"], case["fields"])
        assert {"code": refused.code, "message": refused.message, "settings": refused.settings} == case["refusal"]


def test_migrated_properties_are_the_gems_properties(gem, gem_module):
    """Every mapped case is version 1 properties of this gem: its fields only, and it generates a macro call."""
    import dataclasses
    names = {f.name for f in dataclasses.fields(gem_module.Pivot.PivotProperties)}
    for case in MIGRATE_FROM_CASES:
        if "expected" not in case:
            continue
        props = gem.migrateFrom(case["component"], case["properties"], case["fields"])["properties"]
        assert set(props) <= names and "_oldMacroProperties" not in props, case["id"]
        extra = {"relation_name": props["relation_name"], "schema": props["schema"]}
        assert gem.apply(gem._properties_from(props, **extra)).startswith("{{ prophecy_basics.Pivot("), case["id"]


def test_a_databricks_pivot_keeps_its_calculations_names_rows_and_fixed_values(gem):
    """No grand totals, Automatic names; without the input's columns the schema is left for onChange to fill."""
    v1 = {"mode": "simple", "aggregateFunctions": [_e("SUM", "total"), _e("AVG")], "valueColumn": _e("amount"),
          "pivotColumn": _e("quarter"), "pivotColumnValues": [_e("Q1"), _e("'Q2'", "second")],
          "groupAliases": [_e("region")], "isPivotColumnString": True, "inputAlias": "in0"}
    p = gem.migrateFrom("DbPivot", v1, [])["properties"]
    assert [v["calculation"] for v in p["values"]] == ["sum", "avg"]
    assert [v["alias"] for v in p["values"]] == ["total", None]
    assert p["rows"] == [_e("region")]
    assert p["columns"] == [{"column": _e("quarter"), "valuesMode": "fixed", "values": [_e("Q1"), _e("Q2", "second")]}]
    assert (p["output"]["grandTotals"], p["output"]["columnNames"]) == (False, None)
    assert (p["relation_name"], p["schema"]) == (["in0"], "")


def test_snowflakes_native_pivot_maps_its_aggregate_expression_over_all_columns(gem):
    v1 = {"aggregateExpression": _e("LISTAGG(product, ' | ')", "names"), "pivotColumn": _e("quarter"),
          "pivotColumnValues": [_e("'Q1'"), _e("'Q''4'")], "expressions": []}
    p = gem.migrateFrom("Pivot", v1, [])["properties"]
    assert p["rows"] == [_e("*")]
    assert (p["values"][0]["calculation"], p["values"][0]["alias"], p["separator"]) == ("concat", "names", " | ")
    assert [v["expression"]["expression"] for v in p["columns"][0]["values"]] == ["Q1", "Q'4"]


def test_refusals_carry_the_reason_the_user_sees(gem, gem_module):
    jinja = {"aggregateFunctions": [_e("SUM")], "valueColumn": _e("amount"), "pivotColumn": _e("{{ var('pc') }}"),
             "pivotColumnValues": [_e("Q1")], "groupAliases": [_e("region")]}
    refused = _refusal(gem_module, "DbPivot", jinja)
    assert (refused.code, refused.message, refused.settings) == \
        ("unsupportedSetting", "This Pivot uses Jinja ({{ }}) in its settings, which the new Pivot can't render.",
         ["pivotColumn"])
    assert str(refused) == refused.message

    doubled = dict(jinja, pivotColumn=_e("quarter"), pivotColumnValues=[_e("'a''b'")])
    assert _refusal(gem_module, "BQPivot", doubled).message == \
        "This Pivot has a text ('a''b') with a doubled quote, which BigQuery rejects; the new Pivot can't reproduce it."
    assert _refusal(gem_module, "DbPivot", doubled).message == \
        "This Pivot has a text ('a''b') with a doubled quote, which Databricks reads as two joined texts; the new " \
        "Pivot can't reproduce it."

    # without the input's types a text value that looks like a number would be written as a number
    year = dict(jinja, pivotColumn=_e("year"), pivotColumnValues=[_e("2023")])
    assert _refusal(gem_module, "DbPivot", year).settings == ["pivotColumnValues"]
    assert gem.migrateFrom("DbPivot", year, [["year", "Integer"], ["amount", "Double"]])["gemVersion"] == 1

    assert _refusal(gem_module, "DbPivot", dict(jinja, pivotColumn=_e("quarter"), pivotColumnValues=[None])).message \
        == "This Pivot has an empty entry in pivotColumnValues, which the new Pivot can't read."
    unfinished = _refusal(gem_module, "DbPivot", dict(jinja, pivotColumn=_e("")))
    assert (unfinished.code, unfinished.message) == \
        ("incomplete", "This Pivot has no pivot column yet, so it passes its input through unchanged. "
                       "Finish it or add a new Pivot.")
    other = _refusal(gem_module, "prophecy_basics.UnionByName", {})
    assert (other.code, other.message, other.settings) == \
        ("notSupported", "A prophecy_basics.UnionByName gem can't be upgraded to Pivot.", [])


@pytest.mark.parametrize("data_type, kind", [
    ("String", "text"), ("Varchar(10)", "text"), ("Boolean", "boolean"), ("Date", "date"), ("Timestamp", "timestamp"),
    ("TimestampTZ", "timestamp"), ("Datetime", "datetime"), ("Integer", "number"), ("Bigint", "number"),
    ("Int64", "number"), ("Decimal(10, 2)", "number"), ("Number(38, 0)", "number"), ("BigNumeric", "number"),
    ("HugeInt", "unknown"), ("", "unknown"),
])
def test_column_types_classify_as_the_macro_classifies_them(gem_module, data_type, kind):
    """As macros/Pivot.sql pivot_kind: a type it doesn't know is unknown, and a value whose writing depends on it is
    refused."""
    assert gem_module._pivot_kind([("c", data_type)], "c") == kind
    assert gem_module._pivot_kind([("c", data_type)], "in0.C") == kind


def test_a_pivot_column_the_input_doesnt_have_is_unknown(gem_module):
    assert gem_module._pivot_kind([("a", "Integer")], "b") == "unknown"


ORDERS = [["o_orderkey", "Long"], ["o_orderstatus", "String"], ["o_totalprice", "Decimal(18,2)"],
          ["o_orderpriority", "String"], ["address", "Struct"], ["order", "String"], ["we\"ird", "Double"]]


def _orders_pivot(pivot_column, value_column):
    """A legacy Pivot as code view saves SELECT * FROM (...) PIVOT (SUM(<value>) AS total FOR <pivot> IN
    ('F', 'O'))."""
    return {"aggregateFunctions": [_e("SUM", "total")], "valueColumn": _e(value_column),
            "pivotColumn": _e(pivot_column), "pivotColumnValues": [_e("'F'"), _e("'O'")],
            "groupAliases": [_e("o_orderpriority")], "isPivotColumnString": True, "inputAlias": "in0"}


@pytest.mark.parametrize("component", ["DbPivot", "BQPivot", "DuckDBPivot"])
def test_a_pivot_column_the_input_doesnt_have_is_refused(gem_module, component):
    refused = _refusal(gem_module, component, _orders_pivot("o_status_old", "o_totalprice"), ORDERS)
    assert (refused.code, refused.message, refused.settings) == \
        ("unsupportedSetting", "This Pivot's pivot column o_status_old isn't a column of its input. Pick a column the "
                               "input has, then upgrade again.", ["pivotColumn"])


@pytest.mark.parametrize("component", ["DbPivot", "BQPivot", "DuckDBPivot"])
def test_a_value_column_the_input_doesnt_have_is_refused(gem_module, component):
    refused = _refusal(gem_module, component, _orders_pivot("o_orderstatus", "o_amount_old"), ORDERS)
    assert (refused.code, refused.message, refused.settings) == \
        ("unsupportedSetting", "This Pivot's value column o_amount_old isn't a column of its input. Pick a column the "
                               "input has, then upgrade again.", ["valueColumn"])


def test_snowflake_columns_the_input_doesnt_have_are_refused(gem_module):
    v1 = {"aggregateExpression": _e("SUM(o_amount_old)"), "pivotColumn": _e("O_ORDERSTATUS"),
          "pivotColumnValues": [_e("'F'")], "expressions": []}
    assert _refusal(gem_module, "Pivot", v1, ORDERS).settings == ["aggregateExpression"]
    v1 = dict(v1, aggregateExpression=_e("SUM(O_TOTALPRICE)"), pivotColumn=_e("o_status_old"))
    assert _refusal(gem_module, "Pivot", v1, ORDERS).settings == ["pivotColumn"]


@pytest.mark.parametrize("pivot_column, value_column", [
    ("o_orderstatus", "o_totalprice"),          # as written
    ("O_OrderStatus", "O_TOTALPRICE"),          # names are matched in any case
    ("`o_orderstatus`", "`o_totalprice`"),      # quoted
    ("order", 'we"ird'),                        # a keyword; a quote in the name
])
@pytest.mark.parametrize("component", ["DbPivot", "BQPivot", "DuckDBPivot"])
def test_columns_the_input_has_still_upgrade(gem, component, pivot_column, value_column):
    if component == "DuckDBPivot" and "`" in value_column:
        pytest.skip("DuckDB quotes names with \" : the old gem wrote `o_totalprice` as a name with backticks in it")
    result = gem.migrateFrom(component, _orders_pivot(pivot_column, value_column), ORDERS)
    assert result["gemVersion"] == 1


@pytest.mark.parametrize("pivot_column, aggregate", [
    ("in0.o_orderstatus", "SUM(in0.o_totalprice)"),    # qualified by the input
    ('"O_ORDERSTATUS"', "MAX(address.city)"),         # quoted; a field of a struct column
    ("o_orderstatus", "COUNT(DISTINCT o_totalprice)"),
    ("o_orderstatus", "LISTAGG(o_orderpriority, ', ')"),
    ("o_orderstatus", "MEDIAN(o_totalprice)"),       # another function of one column
])
def test_snowflake_columns_the_input_has_still_upgrade(gem, pivot_column, aggregate):
    """Snowflake's old gem wrote its columns as they are, so a qualified or struct reference reaches the input."""
    v1 = {"aggregateExpression": _e(aggregate), "pivotColumn": _e(pivot_column), "pivotColumnValues": [_e("'F'")],
          "expressions": []}
    assert gem.migrateFrom("Pivot", v1, ORDERS)["gemVersion"] == 1


def test_without_the_inputs_columns_a_missing_column_isnt_judged(gem):
    """An unconnected input, or one whose schema isn't known yet, gives no columns: the upgrade isn't refused for it."""
    assert gem.migrateFrom("DbPivot", _orders_pivot("o_status_old", "o_amount_old"), [])["gemVersion"] == 1


def test_an_unfinished_pivot_is_still_called_unfinished_when_its_value_column_is_missing(gem_module):
    unfinished = dict(_orders_pivot("o_orderstatus", "o_amount_old"), pivotColumnValues=[])
    assert _refusal(gem_module, "DbPivot", unfinished, ORDERS).code == "incomplete"

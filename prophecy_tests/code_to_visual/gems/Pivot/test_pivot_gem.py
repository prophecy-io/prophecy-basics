"""Pivot gem (gems/Pivot.py): the planner's input relations, validate, a Pivot upgraded from a native Pivot fed by
another gem, and the `columns` property name. Needs ComponentBuilderPython 1.8.88 (the rules API); skipped on an
older CBP.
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


def test_no_replace_a_gem_hooks(gem):
    """Pivot declares no replace-a-gem contract: no `replaces`, and no migrateUp / migrateDown of its own (those names
    are the per-gem versioning hooks the sandbox calls)."""
    for name in ("replaces", "migrateUp", "migrateDown"):
        assert name not in type(gem).__dict__, name
    assert not gem.staticAttributesJson().get("replaces")  # CBP before 1.8.88.dev6 still exports "replaces": []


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


def test_validate_asks_for_a_name_for_an_unnamed_rows_expression(gem, gem_module, monkeypatch):
    """A Rows expression without an Output name would be named by the warehouse (PIV-44): it is flagged on its alias.
    Plain columns (also qualified or quoted), All columns and named expressions aren't."""
    import types
    monkeypatch.setattr(gem_module.MacroSpec, "validate", lambda self, context, component: [])
    form = next(f for f in pc.FORMS if f["id"] == "names_filters_calcs")

    def paths(rows):
        props = gem._properties_from({**form, "rows": rows})
        return [(d.path, d.message) for d in gem.validate(None, types.SimpleNamespace(properties=props))]

    flagged = paths([pc.x("region"), pc.x("YEAR(signup_date)"), pc.x("YEAR(signup_date)", "   ")])
    assert flagged == [("properties.rows[1].alias", "Give this expression an output name."),
                       ("properties.rows[2].alias", "Give this expression an output name.")]
    assert paths([pc.x("region"), pc.x("YEAR(signup_date)", "signup_year")]) == []
    assert paths([pc.x("in0.region"), pc.x("`my col`"), pc.x('"Region"')]) == []
    assert paths([pc.x("*")]) == []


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

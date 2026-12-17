"""RunningTotal: order-row validation and the two schema-refresh entry points."""
import json
import sys
from dataclasses import replace

import code_to_visual_runner as c2v

CODE = "{{ prophecy_basics.RunningTotal(['src'], [], ['amount'], 'RunTot_', []) }}"
FIELDS = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in ["id", "amount", "created_at"]])


def order_row(gem, expression, sort_type="asc"):
    module = sys.modules[type(gem).__module__]
    return module.OrderByRule(expression=module.ColumnExpr(expression=expression, format="sql"), sortType=sort_type)


def component_and_context(props):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

    port = NodePort(id="in0", slug="in0", schema=json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="RunningTotal", metadata=SqlNodeMetadata(label="RunningTotal"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=props)
    upstream = NodeConnection(id="k", source="n0", sourcePort="out0", target="c1", targetPort="in0")
    context = SqlContext(graph=SqlGraph(connections=[upstream], nodes={"n0": SqlNodeMetadata(label="src")}),
                         projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})
    return component, context


def order_row_errors(reopen, expressions):
    gem, props = reopen(CODE)
    props = replace(props, orderByColumns=[order_row(gem, e) for e in expressions])
    component, context = component_and_context(props)
    return [d for d in gem.validate(context, component) if "orderByColumns" in d.path]


def test_blank_second_row_is_reported_by_position(reopen):
    errors = order_row_errors(reopen, ["created_at", "   "])

    assert len(errors) == 1
    assert errors[0].message.startswith("Order row 2 has no column or expression")
    assert "orderByColumns[1]" in errors[0].path


def test_blank_row_without_sort_type_is_reported(reopen):
    gem, props = reopen(CODE)
    props = replace(props, orderByColumns=[order_row(gem, "", sort_type="")])
    component, context = component_and_context(props)

    errors = [d for d in gem.validate(context, component) if "orderByColumns" in d.path]

    assert [e.message for e in errors] == ["Order row 1 has no column or expression. Enter one, or remove the row."]


def test_filled_rows_have_no_order_row_error(reopen):
    assert order_row_errors(reopen, ["created_at", "id"]) == []


def test_on_change_and_update_input_port_slug_agree(reopen):
    gem, props = reopen(CODE)
    component, context = component_and_context(props)

    changed = gem.onChange(context, component, component).properties
    refreshed = gem.updateInputPortSlug(component, context).properties

    assert (changed.schema, changed.relation_name) == (refreshed.schema, refreshed.relation_name)
    assert json.loads(changed.schema) == [{"name": f["name"], "dataType": "Integer"} for f in FIELDS]
    assert changed.relation_name == ["src"]

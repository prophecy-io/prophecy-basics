"""Union gem (gems/Union.py): the dialog against the frontend's uiSpec, the rules the backend reads, apply /
loadProperties, onChange (seeding the mapping, the stacking order, port renames), validate, applyPython and
migrateFrom (the old gems it replaces).
Needs ComponentBuilderPython 1.8.88.dev4 (dialog atoms, rules); skipped on an older CBP.
"""
import ast
import dataclasses
import importlib.util
import json
import os
import sys

import re

import pytest

pytest.importorskip("prophecy")
try:
    from prophecy.cb.sql.MacroBuilderBase import InputPortRule, PropertyRule  # noqa: F401  (the rules API)
    from prophecy.cb.ui.uispec import PortDatasetLabel  # noqa: F401  (new in 1.8.88.dev4)
except ImportError:
    pytest.skip("needs ComponentBuilderPython 1.8.88.dev4 (dialog atoms, rules)", allow_module_level=True)

from prophecy.cb.sql.Component import (BasicMacroProperties, Component, MacroParameter, NodePort, NodePorts,
                                       SqlNodeMetadata)
from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from union_render import render_code  # noqa: E402

GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "Union.py")


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("union_gem_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def gem(mod):
    return mod.Union()


def fields(*names):
    return [{"name": n, "dataType": "String"} for n in names]


def port_schema(*names):
    return json.dumps({"fields": [{"name": n, "dataType": {"type": "string"}} for n in names]})


def component(gem, mod, inputs, props=None, port_ids=None):
    """inputs: [(slug, upstream label, [columns])]."""
    ports, nodes, connections = [], {}, []
    for i, (slug, label, cols) in enumerate(inputs):
        pid = port_ids[i] if port_ids else f"p{i}"
        ports.append(NodePort(id=pid, slug=slug, schema=port_schema(*cols) if cols is not None else None))
        nodes[f"n{i}"] = SqlNodeMetadata(label=label)
        connections.append(NodeConnection(id=f"c{i}", source=f"n{i}", sourcePort="out", target="u", targetPort=pid))
    comp = Component(id="u", component="Union", metadata=SqlNodeMetadata(label="Union_1"),
                     ports=NodePorts(inputs=ports, outputs=[NodePort(id="o", slug="out")]),
                     properties=props or mod.Union.UnionProperties())
    context = SqlContext(graph=SqlGraph(connections=connections, nodes=nodes), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    return comp, context


def changed(gem, mod, inputs, old_props, new_props, old_inputs=None, port_ids=None):
    old, _ = component(gem, mod, old_inputs or inputs, old_props, port_ids)
    new, context = component(gem, mod, inputs, new_props, port_ids)
    return gem.onChange(context, old, new).properties


# ---------------------------------------------------------------------------------------------- dialog

def _without_ids(node):
    if isinstance(node, dict):
        return {k: _without_ids(v) for k, v in node.items() if k != "id"}
    if isinstance(node, list):
        return [_without_ids(v) for v in node]
    return node


def test_dialog_is_the_frontend_spec(gem):
    """union_dialog.json: the frontend's final Union mock (unionSpec.ts, Dec 16) next to the Ports column, ignoring
    element ids (CBP numbers them itself)."""
    expected = json.load(open(os.path.join(HERE, "union_dialog.json")))
    assert _without_ids(gem.dialog().json()) == _without_ids(expected)


_BOUND_KEY = {"Atoms.ToggleGroup": "value", "Atoms.Switch": "checked", "Atoms.TextBox": "value"}


def _bound_controls(node, out=None):
    """{property: atom properties} for every ToggleGroup, Switch and TextBox bound to a gem property."""
    out = {} if out is None else out
    if isinstance(node, dict):
        key = _BOUND_KEY.get(node.get("kind"))
        bound = (node.get("properties") or {}).get(key) if key else None
        if isinstance(bound, str) and bound.startswith("${component.properties."):
            out[bound[len("${component.properties."):-1]] = node["properties"]
        for v in node.values():
            _bound_controls(v, out)
    elif isinstance(node, list):
        for v in node:
            _bound_controls(v, out)
    return out


def _nodes(node, out=None):
    out = [] if out is None else out
    if isinstance(node, dict):
        if "kind" in node:
            out.append(node)
        for v in node.values():
            _nodes(v, out)
    elif isinstance(node, list):
        for v in node:
            _nodes(v, out)
    return out


def test_dialog_layout_follows_the_spacing_review(gem):
    """Spacing: theme space variables for every gap (16px between fields, 24px between sections), sm section
    titles, the three choices in one wrapping row, the stacking-order switch's help in the switch, labelled mapping and stacking-order rows."""
    nodes = _nodes(gem.dialog().json())
    stacks = [n["properties"] for n in nodes if n["kind"] == "Layouts.Stack"]
    gaps = {p["gap"] for p in stacks} | {n["properties"]["gap"] for n in nodes if n["kind"] == "Layouts.Columns"}
    assert gaps - {"0", "1rem"} <= {"var(--var-spaces-x%d)" % i for i in (6, 8, 12, 16, 24)}, gaps
    # a TitleElement holds its text in a NativeText child
    titles = {n["contains"][0]["properties"]["value"]: n["properties"] for n in nodes if n["kind"] == "Atoms.Title"}
    assert titles["Line up columns"]["level"] == titles["Rows"]["level"] == "sm"
    assert "Otherwise rows are stacked top port first." not in titles
    row = next(p for p in stacks if p.get("style") == {"flexWrap": "wrap"})
    assert (row["direction"], row["alignY"], row["gap"]) == ("horizontal", "start", "var(--var-spaces-x16)")
    # 24px between sections; 12px under the "Line up columns" heading, 16px between the choices and the switch
    lineup = next(n for n in nodes if n["kind"] == "Layouts.Stack" and n["contains"][0]["kind"] == "Atoms.Title"
                  and n["contains"][0]["contains"][0]["properties"]["value"] == "Line up columns")
    assert lineup["properties"]["gap"] == "var(--var-spaces-x12)"
    assert lineup["contains"][1]["properties"] == {"gap": "var(--var-spaces-x16)"}
    assert lineup["contains"][1]["contains"][0]["properties"] is row
    assert any(p["gap"] == "var(--var-spaces-x24)" for p in stacks)
    fluid = [p for p in stacks if p.get("style", {}).get("flex") == "0 1 calc((900px - 100%) * 999)"]
    assert len(fluid) == 3
    order_switches = [n["properties"] for n in nodes
                      if n["kind"] == "Atoms.Switch" and n["properties"]["label"] == "Set the stacking order"]
    # switched on (with a first stacking-order entry), switched on while stackOrder is still empty, switched off
    assert [s.get("helpText") for s in order_switches] == ["Otherwise rows are stacked top port first.", None, None]
    assert order_switches[1]["hint"] == order_switches[2]["hint"] == "Otherwise rows are stacked top port first."
    waits = [n["properties"] for n in nodes if n["kind"] == "Condition" and n["properties"]["operator"] == "Unary"]
    assert [w["test"] for w in waits] == ["${component.properties.stackOrder.0}"]
    groups = {n["properties"]["title"]: n["properties"] for n in nodes if n["kind"] == "Atoms.ToggleGroup"}
    assert {t: g.get("showSelectedDescription", False) for t, g in groups.items()} == {
        "Match columns": True, "Columns to keep": True, "If the inputs have different columns": False}
    assert all(s["resetProperties"] == [{"property": "${component.properties.stackOrder}", "value": []}]
               for s in order_switches)
    # a Union-only component: no Atoms. prefix
    mapping = next(n["properties"] for n in nodes if n["kind"] == "PortColumnMapping")
    assert mapping["labels"] == "${component.properties.labels}"
    # the mapping table sits 24px above the next choice: its wrapper's 8px bottom padding plus the row's 16px gap
    assert [p for p in stacks if "paddingBottom" in (p.get("style") or {})] == [
        {"gap": "0", "width": "100%", "style": {"paddingBottom": "var(--var-spaces-x8)"}}]
    table = next(n["properties"] for n in nodes if n["kind"] == "Atoms.CodeTable")
    assert _without_ids(table["columns"][0]["component"]) == {"kind": "Atoms.PortDatasetLabel", "properties": {
        "ports": "${component.ports.inputs}", "portSlug": "${record.port}"}}
    # a fixed list of rows: no empty last row
    assert table["appendNewRow"] is False and table["allowAddRow"] is False
    assert any(p.get("width") == "200px" for p in stacks)


def test_every_control_shows_the_new_gem_default(gem, mod):
    """A new gem's settings are None; each control shows DEFAULTS through its defaultValue, the same value apply()
    writes, so the dialog and the generated code agree before anything is touched."""
    controls = _bound_controls(gem.dialog().json())
    assert set(controls) == set(mod.DEFAULTS)
    for prop, atom in controls.items():
        assert atom["defaultValue"] == mod.DEFAULTS[prop], prop
        if "options" in atom:
            assert atom["defaultValue"] in [o["value"] for o in atom["options"]], prop


@pytest.mark.parametrize("settings", [
    {},  # a new gem: every setting absent
    {"columnMatch": "name", "dynamicColumns": False, "preserveDuplicates": True},  # a migrated v1 Union
    {"columnMatch": "name", "keepColumns": "all", "onMismatch": "error", "dynamicColumns": False},  # UnionByName
])
def test_opening_writes_nothing(gem, mod, settings):
    """The defaults live in the dialog spec only: the dialog does not depend on the properties, and the onChange that
    opening a gem runs (old state == new state) leaves every absent setting absent, so the saved JSON and the
    generated SQL stay as they were."""
    setting_names = ("columnMatch", "keepColumns", "onMismatch", "columnMapping", "stackOrder", "setStackOrder",
                     "preserveDuplicates", "addSourceColumn", "sourceColumnName", "dynamicColumns")
    comp, context = component(gem, mod, INPUTS, mod.Union.UnionProperties(**settings))
    before = gem.apply(gem.onChange(context, comp, comp).properties)
    out = gem.onChange(context, comp, comp).properties
    assert {n: getattr(out, n) for n in setting_names} == \
        {n: settings.get(n) for n in setting_names}
    assert gem.apply(out) == before
    # absent keys generate exactly what the defaults written out generate
    if not settings:
        explicit = dataclasses.replace(out, **{k: v for k, v in mod.DEFAULTS.items()})
        assert gem.apply(explicit) == gem.apply(out)


# ---------------------------------------------------------------------------------------------- rules

def test_rules_json(gem):
    attrs = gem.staticAttributesJson()
    assert attrs["isDynamicOutput"] == {"op": "allOf", "rules": [
        {"op": "!=", "path": "dynamicColumns", "value": False},
        {"op": "!=", "path": "columnMatch", "value": "manual"}]}
    assert attrs["materializedInputPorts"] == {"ports": "all", "kind": "table", "when": {"op": "allOf", "rules": [
        {"op": "!=", "path": "dynamicColumns", "value": False},
        {"op": "!=", "path": "columnMatch", "value": "manual"},
        {"op": "anyOf", "rules": [{"op": "!=", "path": "columnMatch", "value": "position"},
                                  {"op": "!=", "path": "onMismatch", "value": "error"}]}]}}


@pytest.mark.parametrize("props,dynamic,split", [
    ({}, True, True),  # a new gem: every setting absent, read columns at run time is on
    ({"dynamicColumns": True, "columnMatch": "name"}, True, True),
    ({"dynamicColumns": False}, False, False),  # a migrated gem
    ({"columnMatch": "manual"}, False, False),
    ({"columnMatch": "position", "onMismatch": "error"}, True, False),  # SELECT * ... UNION: no column list
    ({"columnMatch": "position", "onMismatch": "warn"}, True, True),
])
def test_rules_evaluate(gem, mod, props, dynamic, split):
    p = mod.Union.UnionProperties(**props)
    assert gem.isDynamicOutput.evaluate(p) is dynamic
    assert gem.materializedInputPorts.evaluate(p, 3) == ({0: "table", 1: "table", 2: "table"} if split else {})
    # the backend evaluates the JSON form on the encoded properties
    assert gem.isDynamicOutput.evaluate({"_type": "x", "value": props}) is dynamic


# ---------------------------------------------------------------------------------------------- apply / load

def _reload(gem, code_props):
    params = gem.unloadProperties(code_props).parameters
    return gem.loadProperties(BasicMacroProperties(macroName="Union", projectName="prophecy_basics",
                                                   parameters=[MacroParameter(p.name, p.value) for p in params]))


def test_a_new_gem_writes_the_defaults(gem, mod):
    props = mod.Union.UnionProperties(relation_name=["a", "b"], labels=["A", "B"], slugs=["in0", "in1"],
                                      schemas=[json.dumps(fields("id")), json.dumps(fields("id"))])
    code = gem.apply(props)
    assert code == ("{{ prophecy_basics.Union(relation_name=['a', 'b'], labels=['A', 'B'], schemas=%s, "
                    "slugs=['in0', 'in1'], columnMatch='name', keepColumns='all', onMismatch='warn', columnMapping=[], "
                    "stackOrder=[], preserveDuplicates=true, sourceColumnName='', dynamicColumns=true) }}"
                    % [json.dumps(fields("id")), json.dumps(fields("id"))]), code
    reopened = _reload(gem, props)
    assert (reopened.columnMatch, reopened.keepColumns, reopened.onMismatch, reopened.preserveDuplicates,
            reopened.addSourceColumn, reopened.dynamicColumns, reopened.setStackOrder) == \
        ("name", "all", "warn", True, False, True, False)
    assert gem.apply(reopened) == code


def test_apply_load_round_trip_every_setting(gem, mod):
    props = mod.Union.UnionProperties(
        relation_name=["a", "b", "c"], labels=["A", "B's", "C"], slugs=["in0", "x", "in2"],
        schemas=[json.dumps(fields("id")), json.dumps(fields("ID", "v")), ""],
        columnMatch="manual", keepColumns="common", onMismatch="ignore",
        columnMapping=[mod.ColumnMappingRow(output="id", sources={"in0": "id", "x": "ID", "in2": ""})],
        setStackOrder=True, stackOrder=[mod.StackOrderEntry(port="in2"), mod.StackOrderEntry(port="in0")],
        preserveDuplicates=False, addSourceColumn=True, sourceColumnName="src", dynamicColumns=False,
        _inputRelations=["ref('m__a')", None, "source('s', 't')"])
    code = gem.apply(props)
    assert code.endswith(", dynamicColumns=false, input_relations=[ref('m__a'), none, source('s', 't')]) }}"), code
    assert gem.unloadProperties(props).parameters[-1].name == "input_relations"
    reopened = _reload(gem, props)
    assert reopened._inputRelations == []
    assert gem.apply(dataclasses.replace(reopened, _inputRelations=props._inputRelations)) == code
    # an emptied keyword reads back the same: the planner's relations belong to one build
    params = [p for p in gem.unloadProperties(props).parameters if p.name != "input_relations"]
    emptied = gem.loadProperties(BasicMacroProperties(macroName="Union", projectName="prophecy_basics",
                                                      parameters=params + [MacroParameter("input_relations", "[]")]))
    assert emptied == reopened
    assert [r.sources for r in reopened.columnMapping] == [{"in0": "id", "x": "ID", "in2": ""}]
    assert [e.port for e in reopened.stackOrder] == ["in2", "in0"] and reopened.setStackOrder is True
    assert (reopened.addSourceColumn, reopened.sourceColumnName) == (True, "src")


def test_the_mapping_is_written_only_for_manual(gem, mod):
    props = mod.Union.UnionProperties(relation_name=["a", "b"], slugs=["in0", "in1"], columnMatch="name",
                                      columnMapping=[mod.ColumnMappingRow(output="x", sources={"in0": "x"})],
                                      setStackOrder=False, stackOrder=[mod.StackOrderEntry(port="in1")])
    assert "columnMatch='name', keepColumns='all', onMismatch='warn', columnMapping=[], stackOrder=[], " \
           "preserveDuplicates=true" in gem.apply(props)


# --------------------------------------------------------------------------- the call as code to visual reads it

_UNION_SQL = os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "macros", "Union.sql")


def _signature():
    args = re.search(r"\{% macro Union\((.*?)\)\s*-?%\}", open(_UNION_SQL).read(), re.S).group(1)
    return [a.split("=")[0].strip() for a in args.split(",")]


def _code_to_visual(code):
    """The parameters the backend reads from a saved call (Macro.scala, loading a macro call): a name=value argument
    by its name, a bare one by the name at its position in the macro's signature."""
    call = ast.parse(code.strip()[2:-2].strip(), mode="eval").body
    names = _signature()
    params = [MacroParameter(names[i], ast.get_source_segment(code.strip()[2:-2].strip(), a))
              for i, a in enumerate(call.args)]
    params += [MacroParameter(k.arg, ast.get_source_segment(code.strip()[2:-2].strip(), k.value))
               for k in call.keywords]
    return BasicMacroProperties(macroName="Union", projectName="prophecy_basics", parameters=params)


def _every_setting(mod):
    return mod.Union.UnionProperties(
        relation_name=["a", "b", "c"], labels=["A", "B's", "C"], slugs=["in0", "x", "in2"],
        schemas=[json.dumps(fields("id")), json.dumps(fields("ID", "v")), ""],
        columnMatch="manual", keepColumns="common", onMismatch="ignore",
        columnMapping=[mod.ColumnMappingRow(output="id", sources={"in0": "id", "x": "ID", "in2": ""})],
        setStackOrder=True, stackOrder=[mod.StackOrderEntry(port="in2"), mod.StackOrderEntry(port="in0")],
        preserveDuplicates=False, addSourceColumn=True, sourceColumnName="src", dynamicColumns=False)


def test_every_argument_is_named_in_the_macros_order(gem, mod):
    """apply() and unloadProperties() name every argument, in the order of macros/Union.sql's signature."""
    # input_relations, the signature's last name, is written only when the planner split an input
    for props, names in ((mod.Union.UnionProperties(relation_name=["a", "b"]), _signature()[:-1]),
                         (dataclasses.replace(_every_setting(mod), _inputRelations=["ref('m__a')", None, None]),
                          _signature())):
        call = ast.parse(gem.apply(props)[2:-2].strip(), mode="eval").body
        assert call.args == []
        assert [k.arg for k in call.keywords] == names
        assert [p.name for p in gem.unloadProperties(props).parameters] == names


def test_a_named_call_loads_back(gem, mod):
    props = _every_setting(mod)
    code = gem.apply(props)
    assert gem.loadProperties(_code_to_visual(code)) == _reload(gem, props)
    assert gem.apply(gem.loadProperties(_code_to_visual(code))) == code


def test_a_positional_call_saved_before_still_loads(gem, mod):
    """Calls written before every argument was named (all positional, input_relations as a keyword) read back as the
    same settings, and are written named from then on."""
    props = _every_setting(mod)
    named = gem.apply(props)
    values = [p.value for p in gem.unloadProperties(props).parameters]
    positional = "{{ prophecy_basics.Union(" + ", ".join(values) + ") }}"
    split = "{{ prophecy_basics.Union(" + ", ".join(values) + ", input_relations=[ref('m__a'), none, none]) }}"
    assert gem.loadProperties(_code_to_visual(positional)) == gem.loadProperties(_code_to_visual(named))
    assert gem.loadProperties(_code_to_visual(split)) == gem.loadProperties(_code_to_visual(named))
    assert gem.apply(gem.loadProperties(_code_to_visual(positional))) == named


# ---------------------------------------------------------------------------------------------- onChange

INPUTS = [("in0", "Orders", ["id", "Name", "amt"]), ("in1", "Returns", ["NAME", "id", "extra"])]


def test_onchange_derives_relations_labels_schemas_and_hints(gem, mod):
    comp, context = component(gem, mod, INPUTS + [("archive", "Archive", ["id"])])
    out = gem.onChange(context, comp, comp)
    p = out.properties
    assert p.relation_name == ["Orders", "Returns", "archive"]
    assert p.labels == ["Orders", "Returns", "Archive"]
    assert p.slugs == ["in0", "in1", "archive"]
    assert [f["name"] for f in json.loads(p.schemas[1])] == ["NAME", "id", "extra"]
    assert out.ports.outputs[0].incomingAliases == ["Orders", "Returns", "archive"]
    assert out.ports.outputs[0].description == "Union by column name of Orders, Returns, archive"


def test_switching_to_manual_seeds_by_name_in_stacking_order(gem, mod):
    U = mod.Union.UnionProperties
    old = U(columnMatch="name", setStackOrder=True, stackOrder=[mod.StackOrderEntry(port="in1")])
    p = changed(gem, mod, INPUTS, old, dataclasses.replace(old, columnMatch="manual"))
    # in1 stacks first: its spelling and order lead
    assert [(r.output, r.sources) for r in p.columnMapping] == [
        ("NAME", {"in1": "NAME", "in0": "Name"}), ("id", {"in1": "id", "in0": "id"}),
        ("extra", {"in1": "extra", "in0": ""}), ("amt", {"in1": "", "in0": "amt"})]


def test_switching_from_position_seeds_by_position(gem, mod):
    U = mod.Union.UnionProperties
    old = U(columnMatch="position", keepColumns="all")
    p = changed(gem, mod, INPUTS, old, dataclasses.replace(old, columnMatch="manual"))
    assert [(r.output, r.sources) for r in p.columnMapping] == [
        ("id", {"in0": "id", "in1": "NAME"}), ("Name", {"in0": "Name", "in1": "id"}),
        ("amt", {"in0": "amt", "in1": "extra"})]


def test_common_seeds_only_common_columns_and_existing_mapping_is_kept(gem, mod):
    U = mod.Union.UnionProperties
    old = U(columnMatch="name", keepColumns="common")
    p = changed(gem, mod, INPUTS, old, dataclasses.replace(old, columnMatch="manual"))
    assert [r.output for r in p.columnMapping] == ["id", "Name"]
    mine = [mod.ColumnMappingRow(output="k", sources={"in0": "id", "in1": ""})]
    p = changed(gem, mod, INPUTS, old, dataclasses.replace(old, columnMatch="manual", columnMapping=mine))
    assert [r.output for r in p.columnMapping] == ["k"]


def test_stacking_order_fills_keeps_appends_and_drops(gem, mod):
    U = mod.Union.UnionProperties
    three = INPUTS + [("in2", "More", ["id"])]
    p = changed(gem, mod, three, U(setStackOrder=False), U(setStackOrder=True))
    assert [e.port for e in p.stackOrder] == ["in0", "in1", "in2"]
    # known kept in their order, a new port appended, a deleted one dropped
    order = U(setStackOrder=True, stackOrder=[mod.StackOrderEntry(port="in2"), mod.StackOrderEntry(port="gone"),
                                              mod.StackOrderEntry(port="in0")])
    p = changed(gem, mod, three, order, order)
    assert [e.port for e in p.stackOrder] == ["in2", "in0", "in1"]
    # off: left as it is (the dialog resets it to [])
    p = changed(gem, mod, three, U(setStackOrder=False), U(setStackOrder=False))
    assert p.stackOrder is None


def test_manual_mapping_follows_the_ports(gem, mod):
    U = mod.Union.UnionProperties
    mapping = [mod.ColumnMappingRow(output="id", sources={"in0": "id", "gone": "x"})]
    props = U(columnMatch="manual", columnMapping=mapping)
    p = changed(gem, mod, INPUTS, props, props)
    assert p.columnMapping[0].sources == {"in0": "id", "in1": ""}


def test_a_renamed_port_is_renamed_everywhere(gem, mod):
    U = mod.Union.UnionProperties
    props = U(columnMatch="manual", setStackOrder=True,
              stackOrder=[mod.StackOrderEntry(port="in1"), mod.StackOrderEntry(port="in0")],
              columnMapping=[mod.ColumnMappingRow(output="id", sources={"in0": "id", "in1": "id"})])
    renamed = [("in0", "Orders", ["id"]), ("returns", "Returns", ["id"])]
    p = changed(gem, mod, renamed, props, props, old_inputs=[("in0", "Orders", ["id"]), ("in1", "Returns", ["id"])],
                port_ids=["p0", "p1"])
    assert [e.port for e in p.stackOrder] == ["returns", "in0"]
    assert p.columnMapping[0].sources == {"in0": "id", "returns": "id"}

    # updateInputPortSlug: the old slugs come from the properties
    comp, context = component(gem, mod, renamed, dataclasses.replace(props, slugs=["in0", "in1"]))
    p = gem.updateInputPortSlug(comp, context).properties
    assert [e.port for e in p.stackOrder] == ["returns", "in0"] and p.slugs == ["in0", "returns"]
    assert p.columnMapping[0].sources == {"in0": "id", "returns": "id"}


THREE = [("in0", "A", ["id", "a"]), ("in1", "B", ["id", "b"]), ("in2", "C", ["id", "c"])]
MAPPED = [("id", {"in0": "id", "in1": "id", "in2": "id"}), ("v", {"in0": "a", "in1": "b", "in2": "c"})]


def _mapped_props(mod, **extra):
    return mod.Union.UnionProperties(
        columnMatch="manual", setStackOrder=True, slugs=["in0", "in1", "in2"],
        stackOrder=[mod.StackOrderEntry(port="in2"), mod.StackOrderEntry(port="in0"), mod.StackOrderEntry(port="in1")],
        columnMapping=[mod.ColumnMappingRow(output=o, sources=dict(s)) for o, s in MAPPED], **extra)


def test_ports_renamed_by_position_keep_the_settings(gem, mod):
    """Rebuilt from code, the ports take the upstream names and the old and new state are the same component: the
    settings' slugs follow the ports by position, so no mapping source or stacking order entry is lost."""
    renamed = [("src_a", "A", ["id", "a"]), ("orders_b", "B", ["id", "b"]), ("clean_orders", "C", ["id", "c"])]
    comp, context = component(gem, mod, renamed, _mapped_props(mod))
    p = gem.onChange(context, comp, comp).properties
    assert p.slugs == ["src_a", "orders_b", "clean_orders"]
    assert [e.port for e in p.stackOrder] == ["clean_orders", "src_a", "orders_b"]
    assert [(r.output, r.sources) for r in p.columnMapping] == [
        ("id", {"src_a": "id", "orders_b": "id", "clean_orders": "id"}),
        ("v", {"src_a": "a", "orders_b": "b", "clean_orders": "c"})]


def test_an_edit_with_the_same_ports_keeps_the_mapping(gem, mod):
    props = _mapped_props(mod)
    p = changed(gem, mod, THREE, props, dataclasses.replace(props, keepColumns="common"))
    assert [e.port for e in p.stackOrder] == ["in2", "in0", "in1"]
    assert [(r.output, r.sources) for r in p.columnMapping] == MAPPED


def test_a_deleted_port_drops_only_its_sources(gem, mod):
    props = _mapped_props(mod)
    kept = [THREE[0], THREE[2]]
    old, _ = component(gem, mod, THREE, props, port_ids=["p0", "p1", "p2"])
    new, context = component(gem, mod, kept, props, port_ids=["p0", "p2"])
    p = gem.onChange(context, old, new).properties
    assert p.slugs == ["in0", "in2"]
    assert [e.port for e in p.stackOrder] == ["in2", "in0"]
    assert [(r.output, r.sources) for r in p.columnMapping] == [
        ("id", {"in0": "id", "in2": "id"}), ("v", {"in0": "a", "in2": "c"})]


def test_a_port_deleted_and_another_added_keeps_the_kept_ports(gem, mod):
    """Same count, different ports: the ports still there keep their sources, the new one starts empty."""
    props = _mapped_props(mod)
    now = [THREE[0], THREE[2], ("in3", "D", ["id", "d"])]
    old, _ = component(gem, mod, THREE, props, port_ids=["p0", "p1", "p2"])
    new, context = component(gem, mod, now, props, port_ids=["p0", "p2", "p3"])
    p = gem.onChange(context, old, new).properties
    assert [(r.output, r.sources) for r in p.columnMapping] == [
        ("id", {"in0": "id", "in2": "id", "in3": ""}), ("v", {"in0": "a", "in2": "c", "in3": ""})]


# ---------------------------------------------------------------------------------------------- validate

def diagnostics(gem, mod, inputs, **props):
    comp, context = component(gem, mod, inputs)
    comp = gem.onChange(context, comp, comp)
    comp = comp.bindProperties(dataclasses.replace(comp.properties, **props))
    return [(d.path, d.severity.name, d.message) for d in gem.validate(context, comp)]


def messages(ds, severity):
    return [m for _, s, m in ds if s == severity]


def test_validate_fewer_than_two_inputs(gem, mod):
    assert "Connect at least two inputs." in messages(diagnostics(gem, mod, INPUTS[:1]), "Error")


def test_validate_warns_missing_columns_per_input(gem, mod):
    ds = diagnostics(gem, mod, INPUTS)
    assert any("Orders is missing extra" in m and "Returns is missing amt" in m for m in messages(ds, "Warning"))
    ds = diagnostics(gem, mod, INPUTS, onMismatch="ignore")
    assert not any("different columns" in m for m in messages(ds, "Warning"))


def test_validate_stop_the_run_names_the_inputs(gem, mod):
    # By position, one input narrower than the others: with "Stop the run" the gem says the run stops, naming the
    # input (as an error when it reads the port schemas, a warning when it reads the columns at run time).
    narrow = [INPUTS[0], ("in1", "Returns", ["NAME"])]
    ds = diagnostics(gem, mod, narrow, columnMatch="position", onMismatch="error", dynamicColumns=False)
    stops = [m for m in messages(ds, "Error") if "so the run stops" in m]
    assert len(stops) == 1 and "has 1 of" in stops[0]
    ds = diagnostics(gem, mod, narrow, columnMatch="position", onMismatch="error", dynamicColumns=True)
    assert not any("so the run stops" in m for m in messages(ds, "Error"))
    assert any("so the run stops" in m for m in messages(ds, "Warning"))
    ds = diagnostics(gem, mod, [INPUTS[0], ("in1", "Returns", ["a", "b", "c"])], columnMatch="position", onMismatch="error",
                     dynamicColumns=False)
    assert not any("so the run stops" in m for m in messages(ds, "Error") + messages(ds, "Warning"))


def test_validate_case_only_differences(gem, mod):
    ds = diagnostics(gem, mod, INPUTS, onMismatch="ignore")
    assert any("differ only in case (Name / NAME)" in m for m in messages(ds, "Warning"))


@pytest.mark.parametrize("name,expected", [
    ("", "Enter a name for the source column."),
    ("a\"b", "can't contain quotes"),
    ("{{ x }}", "can't contain quotes"),
    ("ID", "already has a column named ID"),
])
def test_validate_source_column_name(gem, mod, name, expected):
    ds = diagnostics(gem, mod, INPUTS, addSourceColumn=True, sourceColumnName=name)
    assert any(expected in m for m in messages(ds, "Error")), ds


def test_validate_manual_rows(gem, mod):
    rows = [mod.ColumnMappingRow(output="", sources={}), mod.ColumnMappingRow(output="a", sources={"in0": "id"}),
            mod.ColumnMappingRow(output="A", sources={"in0": "nope"})]
    ds = messages(diagnostics(gem, mod, INPUTS, columnMatch="manual", columnMapping=rows), "Error")
    assert "Name the output column." in ds
    assert "The output column A is listed twice." in ds
    assert "The input Orders has no column nope." in ds


def test_validate_refuses_jinja_in_labels(gem, mod):
    ds = diagnostics(gem, mod, [("in0", "{{ evil }}", ["id"]), ("in1", "B", ["id"])])
    assert any("Jinja" in m for m in messages(ds, "Error"))


# ---------------------------------------------------------------------------------------------- warehouses

def test_warehouses(gem):
    """The warehouses Union is offered on."""
    assert {p.name for p in gem.supportedProviderTypes} == {"Databricks", "Snowflake", "BigQuery", "ProphecyManaged"}


def test_replaces_the_native_unions_and_union_by_name(gem):
    """Union replaces the native Union kinds and prophecy_basics.UnionByName through migrateFrom; it has no
    per-version hooks of its own."""
    assert gem.replaces == ["Union", "SFUnion", "BQUnion", "prophecy_basics.UnionByName"]
    for name in ("migrateUp", "migrateDown"):
        assert name not in type(gem).__dict__, name


def _union(mod, relations, schemas, slugs=None, **settings):
    """Union properties with input columns as shown in the ports (dynamicColumns off), all columns, no stacking order
    and no source column; `schemas` are port schemas (JSON objects or field lists)."""
    return mod.Union.UnionProperties(
        relation_name=list(relations), schemas=[mod._schema_json(s) for s in schemas],
        slugs=list(slugs if slugs is not None else [f"in{i}" for i in range(len(relations))]),
        keepColumns="all", setStackOrder=False, addSourceColumn=False, dynamicColumns=False, **settings)


# ---------------------------------------------------------------------------------------------- same rows as the old gems

def _duckdb():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 AS SELECT * FROM (VALUES (1, 'x', 1.5), (1, 'x', 1.5)) t(id, Name, amt)")
    con.execute("CREATE TABLE in1 AS SELECT * FROM (VALUES ('y', 2, 'e'), ('x', 1, 'f')) t(NAME, id, extra)")
    con.execute("CREATE TABLE in2 AS SELECT * FROM (VALUES (3, 'z', 2.5)) t(id, Name, amt)")
    return con


def _rows(con, sql):
    cur = con.execute(sql)
    return [c[0] for c in cur.description], sorted(map(repr, cur.fetchall()))


@pytest.mark.parametrize("preserve", [True, False])
def test_by_position_union_gives_the_native_union_rows(gem, mod, preserve):
    """By position, all columns, stop the run on a mismatch: the rows of the native Union."""
    con = _duckdb()
    v1_sql = "SELECT * FROM in0 UNION ALL SELECT * FROM in2" if preserve else \
        "SELECT * FROM in0 UNION SELECT * FROM in2"
    cols = json.loads(port_schema("id", "Name", "amt"))
    props = _union(mod, ["in0", "in2"], [cols, cols], slugs=["in0", "in2"], columnMatch="position",
                   onMismatch="error", preserveDuplicates=preserve)
    sql = render_code("duckdb", gem.apply(props))
    assert sql == v1_sql.replace(" UNION", "\nUNION")
    assert _rows(con, sql) == _rows(con, v1_sql)


@pytest.mark.parametrize("ops", ["allowMissingColumns", "nameBasedUnionOperation"])
def test_by_name_union_gives_the_union_by_name_rows(gem, mod, ops):
    """By name, all columns, duplicates kept; continue quietly (allowMissingColumns) or stop the run
    (nameBasedUnionOperation) on a mismatch: the rows of prophecy_basics.UnionByName."""
    con = _duckdb()
    schemas = [json.dumps([{"name": n, "dataType": "x"} for n in cols]) for cols in
               (["id", "Name", "amt"], ["id", "Name", "amt"] if ops != "allowMissingColumns" else ["NAME", "id", "extra"])]
    second = "in2" if ops != "allowMissingColumns" else "in1"
    old_code = "{{ prophecy_basics.UnionByName(['in0', '%s'], %s, '%s') }}" % (second, schemas, ops)
    old_sql = render_code("duckdb", old_code, macro_files=("UnionByName.sql",))
    props = _union(mod, ["in0", second], [json.loads(s) for s in schemas], columnMatch="name",
                   onMismatch="ignore" if ops == "allowMissingColumns" else "error", preserveDuplicates=True)
    new_sql = render_code("duckdb", gem.apply(props))
    assert _rows(con, new_sql) == _rows(con, old_sql)


# ---------------------------------------------------------------------------------------------- applyPython

@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")  # noqa: F841
    from pyspark.sql import SparkSession
    try:
        session = SparkSession.builder.master("local[1]").appName("union-gem").getOrCreate()
    except Exception as e:  # no Java
        pytest.skip(f"Spark unavailable: {e}")
    yield session
    session.stop()


def _python(gem, mod, spark, **props):
    a = spark.createDataFrame([(1, "x", 1.5), (1, "x", 1.5)], "id int, Name string, amt double")
    b = spark.createDataFrame([("y", 2, "e")], "NAME string, id int, extra string")
    g = mod.Union()
    g.props = mod.Union.UnionProperties(slugs=["in0", "in1"], labels=["A", "B"], **props)
    out = g.applyPython(spark, a, b)
    return out.columns, sorted((tuple(r) for r in out.collect()), key=repr)


def test_apply_python(gem, mod, spark):
    cols, rows = _python(gem, mod, spark)
    assert cols == ["id", "Name", "amt", "extra"]
    assert rows == sorted([(1, "x", 1.5, None), (1, "x", 1.5, None), (2, "y", None, "e")], key=repr)
    cols, rows = _python(gem, mod, spark, keepColumns="common", preserveDuplicates=False, addSourceColumn=True,
                         setStackOrder=True, stackOrder=[mod.StackOrderEntry(port="in1")])
    assert cols == ["NAME", "id", "source"] and rows == sorted([("x", 1, "A"), ("y", 2, "B")], key=repr)
    cols, rows = _python(gem, mod, spark, columnMatch="manual", columnMapping=[
        mod.ColumnMappingRow(output="k", sources={"in0": "id", "in1": ""})])
    assert cols == ["k"] and rows == sorted([(None,), (1,), (1,)], key=repr)
    with pytest.raises(Exception, match="input 'A' is missing extra"):
        _python(gem, mod, spark, onMismatch="error")


# ---------------------------------------------------------------------------------------------- after gem/migrate

def _resolved_slugs(component, connections, multi_output_ports):
    """The input port slugs Prophecy sets after the sandbox's updateInputPortSlug (MultiPortSlugUtils.
    resolveMacroGemInputPortSlug): `<label>_<port>` for an upstream with several outputs, else `in<i>`."""
    ports = []
    for i, port in enumerate(component.ports.inputs):
        conn = next(c for c in connections if c.targetPort == port.id)
        slug = multi_output_ports.get((conn.source, conn.sourcePort), f"in{i}")
        ports.append(dataclasses.replace(port, slug=slug))
    return dataclasses.replace(component, ports=dataclasses.replace(component.ports, inputs=ports))


@pytest.mark.parametrize("preserve", [True, False])
def test_migrated_union_fed_by_gems_reads_their_ctes(gem, mod, preserve):
    """Regression (union_demo): a Union migrated from a native Union whose inputs are a seed, a gem (formula_1) and
    Filter's `out` port carries the native gem's slugs (here stale: customers_2023 on every port). Prophecy's
    gem/migrate then runs updateInputPortSlug and onChange with the graph that holds the gem, as an edit does: each
    input reads its upstream CTE (customers_2023, formula_1, filter_1_out), not the native slug, and the model gives
    the old gem's rows on DuckDB."""
    duckdb = pytest.importorskip("duckdb")
    cols = ["id", "Name", "amt"]
    stale = ["customers_2023", "customers_2023", "customers_2023"]
    port = json.loads(port_schema(*cols))
    migrated_props = _union(mod, stale, [port, port, port], slugs=stale, columnMatch="position", onMismatch="error",
                            preserveDuplicates=preserve)

    port_ids = ["p0", "p1", "p2"]
    sources = [("seed", "out", "customers_2023"), ("formula", "out", "formula_1"), ("filter", "f_out", "filter_1")]
    ports = [NodePort(id=pid, slug=slug, schema=port_schema(*cols)) for pid, slug in zip(port_ids, stale)]
    migrated = Component(id="u", component="Union", metadata=SqlNodeMetadata(label="customers_all"),
                         ports=NodePorts(inputs=ports, outputs=[NodePort(id="o", slug="out")]),
                         properties=migrated_props)
    connections = [NodeConnection(id=f"c{i}", source=src, sourcePort=sport, target="u", targetPort=pid)
                   for i, ((src, sport, _), pid) in enumerate(zip(sources, port_ids))]
    context_ = SqlContext(graph=SqlGraph(connections=connections,
                                         nodes={src: SqlNodeMetadata(label=label) for src, _, label in sources}),
                          projectName="p", projectMacros=[], dependencyProjectMacros={})

    slugged = gem.updateInputPortSlug(migrated, context_)
    slugged = _resolved_slugs(slugged, connections, {("filter", "f_out"): "filter_1_out"})
    props = gem.onChange(context_, migrated, slugged).properties
    assert props.relation_name == ["customers_2023", "formula_1", "filter_1_out"]
    assert props.slugs == ["in0", "in1", "filter_1_out"]

    con = duckdb.connect()
    model = ("WITH customers_2023 AS (SELECT * FROM (VALUES (1, 'x', 1.5), (1, 'x', 1.5)) t(id, Name, amt)), "
             "formula_1 AS (SELECT id + 10 AS id, Name, amt * 2 AS amt FROM customers_2023), "
             "filter_1_out AS (SELECT * FROM (VALUES (3, 'z', 2.5)) t(id, Name, amt)), "
             "customers_all AS ({sql}) SELECT * FROM customers_all")
    op = " UNION ALL " if preserve else " UNION "
    v1_sql = op.join(f"SELECT * FROM {r}" for r in ["customers_2023", "formula_1", "filter_1_out"])
    new_sql = render_code("duckdb", gem.apply(props))
    assert _rows(con, model.format(sql=new_sql)) == _rows(con, model.format(sql=v1_sql))
    # before the fix: the migrated gem read the native slug for every input, never formula_1
    stale_sql = render_code("duckdb", gem.apply(migrated_props))
    assert "formula_1" not in stale_sql


# ---------------------------------------------------------------------------------------------- migrateFrom

with open(os.path.join(HERE, "migrate_from_cases.json"), encoding="utf-8") as _f:
    MIGRATE_FROM_CASES = json.load(_f)


def _refusal(mod, component, properties):
    with pytest.raises(mod.MigrationRefused) as refused:
        mod.Union().migrateFrom(component, properties, [])
    return refused.value


@pytest.mark.parametrize("case", MIGRATE_FROM_CASES, ids=[c["id"] for c in MIGRATE_FROM_CASES])
def test_migrate_from_golden_case(gem, mod, case):
    """Each case: a native Union kind's saved properties, and the new gem's properties or the refusal. Recorded from
    the first mapping (Python, then the backend's NativeGemReplacements); the mapping must not drift."""
    if "expected" in case:
        assert gem.migrateFrom(case["component"], case["properties"], case["fields"]) == \
            {"properties": case["expected"], "gemVersion": 1}
    else:
        refused = _refusal(mod, case["component"], case["properties"])
        assert {"code": refused.code, "message": refused.message, "settings": refused.settings} == case["refusal"]


def test_a_native_union_stacks_by_position_stops_on_a_mismatch_and_keeps_its_duplicate_setting(gem):
    """Input schemas are left empty (one per input): onChange fills relations, labels, schemas and slugs."""
    p = gem.migrateFrom("Union", {"operationType": "union", "preserveDuplicates": True, "useMinus": False,
                                  "inputAliases": ["in0", "in1"]}, [])["properties"]
    assert (p["columnMatch"], p["keepColumns"], p["onMismatch"]) == ("position", "all", "error")
    assert p["preserveDuplicates"] is True and p["dynamicColumns"] is False
    assert (p["slugs"], p["schemas"]) == (["in0", "in1"], ["", ""])


def test_native_refusals_carry_the_reason_the_user_sees(mod):
    intersect = _refusal(mod, "SFUnion", {"operationType": "intersect", "preserveDuplicates": False})
    assert (intersect.code, intersect.message, intersect.settings) == \
        ("unsupportedSetting", "This gem is an Intersect; the new Union only stacks rows.", ["operationType"])
    assert str(intersect) == intersect.message
    assert _refusal(mod, "Union", {"useMinus": True}).message == \
        "This gem writes MINUS, which the new Union doesn't support."
    other = _refusal(mod, "DbPivot", {})
    assert (other.code, other.message, other.settings) == ("notSupported", "A DbPivot gem can't be upgraded to Union.",
                                                           [])


def test_migrated_properties_are_the_gems_properties(gem, mod):
    """Every mapped old gem is version 1 properties of this gem: its fields only, and it generates a macro call."""
    names = {f.name for f in dataclasses.fields(mod.Union.UnionProperties)}
    olds = [(c["component"], c["properties"]) for c in MIGRATE_FROM_CASES if "expected" in c] + \
        [("prophecy_basics.UnionByName", {"relation_name": ["a", "b"], "schemas": ["[]", "[]"]})]
    for component, properties in olds:
        props = gem.migrateFrom(component, properties, [])["properties"]
        assert set(props) <= names and "_oldMacroProperties" not in props, component
        assert gem.apply(mod.Union.UnionProperties(**props)).startswith("{{ prophecy_basics.Union("), component

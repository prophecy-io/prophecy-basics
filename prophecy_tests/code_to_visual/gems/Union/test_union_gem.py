"""Union gem (gems/Union.py): the dialog against the frontend's uiSpec, the rules the backend reads, apply /
loadProperties, onChange (seeding the mapping, the stacking order, port renames), validate, migrateUp and
applyPython. Needs ComponentBuilderPython 1.8.88.dev4 (dialog atoms, rules, migrate API); skipped on an older CBP.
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
    from prophecy.cb.sql.MacroBuilderBase import MigrateContext, MigrateResult, OldGem
    from prophecy.cb.ui.uispec import PortDatasetLabel  # noqa: F401  (new in 1.8.88.dev4)
    from prophecy.cb.sql.providerTypes import ProviderTypeEnum
except ImportError:
    pytest.skip("needs ComponentBuilderPython 1.8.88.dev4 (dialog atoms, rules, migrate API)", allow_module_level=True)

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
    """Spacing: theme space variables for every gap, sm section titles, the three choices in one
    wrapping row, the stacking-order switch's help in the switch, labelled mapping and stacking-order rows."""
    nodes = _nodes(gem.dialog().json())
    stacks = [n["properties"] for n in nodes if n["kind"] == "Layouts.Stack"]
    gaps = {p["gap"] for p in stacks} | {n["properties"]["gap"] for n in nodes if n["kind"] == "Layouts.Columns"}
    assert gaps - {"0", "1rem"} <= {"var(--var-spaces-x%d)" % i for i in (6, 8, 12, 16, 20)}, gaps
    # a TitleElement holds its text in a NativeText child
    titles = {n["contains"][0]["properties"]["value"]: n["properties"] for n in nodes if n["kind"] == "Atoms.Title"}
    assert titles["Line up columns"]["level"] == titles["Rows"]["level"] == "sm"
    assert "Otherwise rows are stacked top port first." not in titles
    row = next(p for p in stacks if p.get("style") == {"flexWrap": "wrap"})
    assert (row["direction"], row["alignY"], row["gap"]) == ("horizontal", "start", "var(--var-spaces-x12)")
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
    assert any(p.get("style") == {"paddingBottom": "var(--var-spaces-x8)"} and p.get("width") == "100%" for p in stacks)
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
    assert attrs["replaces"] == [{"component": "Union"}, {"component": "SFUnion"}, {"component": "BQUnion"},
                                 {"component": "UnionByName", "projectName": "prophecy_basics", "name": "UnionByName"}]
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


# ---------------------------------------------------------------------------------------------- migrateUp

def context(*schemas, dialect=ProviderTypeEnum.Databricks):
    return MigrateContext(dialect, [json.loads(port_schema(*s)) for s in schemas])


@pytest.mark.parametrize("component_name", ["Union", "SFUnion", "BQUnion"])
@pytest.mark.parametrize("preserve", [True, False, None])
def test_migrate_up_native_union(gem, component_name, preserve):
    v1 = {"operationType": "union", "useMinus": False, "inputAliases": ["in0", "in1"]}
    if preserve is not None:
        v1["preserveDuplicates"] = preserve
    result = gem.migrateUp(OldGem(component_name, None, v1), context(["id"], ["id"]))
    assert result.isOk, result
    p = result.properties
    assert (p.columnMatch, p.keepColumns, p.onMismatch, p.preserveDuplicates, p.addSourceColumn, p.setStackOrder,
            p.dynamicColumns) == ("position", "all", "error", bool(preserve), False, False, False)
    assert p.slugs == ["in0", "in1"] and json.loads(p.schemas[0]) == [{"name": "id", "dataType": "string"}]


@pytest.mark.parametrize("v1,settings", [
    ({"operationType": "intersect", "preserveDuplicates": False}, ["operationType"]),
    ({"operationType": "except"}, ["operationType"]),
    ({"operationType": "union", "useMinus": True}, ["useMinus"]),
    ({"operationType": "except", "useMinus": True}, ["operationType", "useMinus"]),
])
def test_migrate_up_native_refusals(gem, v1, settings):
    result = gem.migrateUp(OldGem("SFUnion", None, v1), context())
    assert not result.isOk
    assert (result.code, result.settings) == ("unsupportedSetting", settings)
    assert result.message


@pytest.mark.parametrize("ops,on_mismatch", [("allowMissingColumns", "ignore"),
                                             ("nameBasedUnionOperation", "error")])
def test_migrate_up_union_by_name(gem, ops, on_mismatch):
    info = {"projectName": "prophecy_basics", "name": "UnionByName"}
    # a package gem's properties as stored: the sandbox encoder's {"_type", "value"} wrappers
    stored = {"_type": "UnionByName.UnionByNameProperties",
              "value": {"relation_name": ["a", "b"], "schemas": [], "missingColumnOps": ops}}
    result = gem.migrateUp(OldGem("UnionByName", info, stored), context(["id"], ["id", "x"]))
    assert result.isOk, result
    p = result.properties
    assert (p.columnMatch, p.keepColumns, p.onMismatch, p.preserveDuplicates, p.dynamicColumns) == \
        ("name", "all", on_mismatch, True, False)
    assert p.relation_name == ["a", "b"] and p.slugs == ["in0", "in1"]


def test_migrate_up_other_gems_refused(gem):
    result = gem.migrateUp(OldGem("Join", None, {}), context())
    assert isinstance(result, MigrateResult)
    assert (result.isOk, result.code) == (False, "notSupported")


def test_migrate_down_is_the_default(gem):
    """Migrating Union down to an older kind isn't defined: the framework's default refuses it."""
    assert "migrateDown" not in type(gem).__dict__
    from prophecy.cb.sql.MacroBuilderBase import GemRef
    result = gem.migrateDown(GemRef("Union"), context())
    assert (result.isOk, result.code) == (False, "notSupported")


def test_replaces_and_warehouses(gem):
    """The gems Union migrates up from, and the warehouses it (and so migrating to it) is offered on."""
    assert gem.staticAttributesJson()["replaces"] == [
        {"component": "Union"}, {"component": "SFUnion"}, {"component": "BQUnion"},
        {"component": "UnionByName", "projectName": "prophecy_basics", "name": "UnionByName"}]
    assert {p.name for p in gem.supportedProviderTypes} == {"Databricks", "Snowflake", "BigQuery", "ProphecyManaged"}


def test_sandbox_entry_point(gem):
    from prophecy.cb.sql.MacroBuilderBase import full_migrate
    out = full_migrate(gem, "up", {"component": "BQUnion", "componentInfo": None,
                                   "properties": {"operationType": "union", "preserveDuplicates": True,
                                                  "inputAliases": ["in0", "in1"]}},
                       None, {"dialect": "BigQuery", "inputSchemas": [json.loads(port_schema("id"))] * 2})
    assert out["status"] == "ok", out
    assert (out["gem"]["component"], out["gem"]["componentInfo"]) == \
        ("Union", {"projectName": "prophecy_basics", "name": "Union"})
    assert "_oldMacroProperties" in json.dumps(out["gem"]["properties"])
    by_name = full_migrate(gem, "up", json.dumps({
        "component": "UnionByName", "componentInfo": {"projectName": "prophecy_basics", "name": "UnionByName"},
        "properties": {"relation_name": ["a", "b"], "missingColumnOps": "nameBasedUnionOperation"}}),
        None, json.dumps({"dialect": "Snowflake"}))
    assert by_name["status"] == "ok", by_name
    assert '"onMismatch": "error"' in json.dumps(by_name["gem"]["properties"])
    refused = full_migrate(gem, "up", {"component": "Union", "properties": {"operationType": "intersect"}},
                           None, {"dialect": "Databricks"})
    assert refused["status"] == "refused" and refused["refusal"]["settings"] == ["operationType"]
    unknown = full_migrate(gem, "up", {"component": "UnionByName",
                                       "componentInfo": {"projectName": "prophecy_basics", "name": "UnionByName"},
                                       "properties": {"missingColumnOps": "somethingElse"}},
                           None, {"dialect": "Databricks"})
    assert unknown["status"] == "refused" and unknown["refusal"]["settings"] == ["missingColumnOps"]
    down = full_migrate(gem, "down", {"component": "Union", "componentInfo": {"projectName": "prophecy_basics",
                                                                              "name": "Union"}, "properties": {}},
                        {"component": "Union"}, {"dialect": "Databricks"})
    assert down["status"] == "refused" and down["refusal"]["code"] == "notSupported"


# ---------------------------------------------------------------------------------------------- same rows after migrateUp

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
def test_migrated_native_union_gives_the_same_rows(gem, preserve):
    con = _duckdb()
    v1_sql = "SELECT * FROM in0 UNION ALL SELECT * FROM in2" if preserve else \
        "SELECT * FROM in0 UNION SELECT * FROM in2"
    result = gem.migrateUp(OldGem("Union", None, {"operationType": "union", "preserveDuplicates": preserve,
                                                     "inputAliases": ["in0", "in2"]}),
                             context(["id", "Name", "amt"], ["id", "Name", "amt"]))
    sql = render_code("duckdb", gem.apply(result.properties))
    assert sql == v1_sql.replace(" UNION", "\nUNION")
    assert _rows(con, sql) == _rows(con, v1_sql)


@pytest.mark.parametrize("ops", ["allowMissingColumns", "nameBasedUnionOperation"])
def test_migrated_union_by_name_gives_the_same_rows(gem, ops):
    con = _duckdb()
    schemas = [json.dumps([{"name": n, "dataType": "x"} for n in cols]) for cols in
               (["id", "Name", "amt"], ["id", "Name", "amt"] if ops != "allowMissingColumns" else ["NAME", "id", "extra"])]
    second = "in2" if ops != "allowMissingColumns" else "in1"
    old_code = "{{ prophecy_basics.UnionByName(['in0', '%s'], %s, '%s') }}" % (second, schemas, ops)
    old_sql = render_code("duckdb", old_code, macro_files=("UnionByName.sql",))
    info = {"projectName": "prophecy_basics", "name": "UnionByName"}
    result = gem.migrateUp(OldGem("UnionByName", info, {"relation_name": ["in0", second], "missingColumnOps": ops}),
                             MigrateContext(ProviderTypeEnum.ProphecyManaged, [json.loads(s) for s in schemas]))
    new_sql = render_code("duckdb", gem.apply(result.properties))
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
def test_migrated_union_fed_by_gems_reads_their_ctes(gem, preserve):
    """Regression (union_demo): a native Union whose inputs are a seed, a gem (formula_1) and
    Filter's `out` port is migrated with the native gem's slugs (here stale: customers_2023 on every port). Prophecy's
    gem/migrate then runs updateInputPortSlug and onChange with the graph that holds the gem, as an edit does: each
    input reads its upstream CTE (customers_2023, formula_1, filter_1_out), not the native slug, and the model gives
    the old gem's rows on DuckDB."""
    duckdb = pytest.importorskip("duckdb")
    cols = ["id", "Name", "amt"]
    stale = ["customers_2023", "customers_2023", "customers_2023"]
    result = gem.migrateUp(OldGem("Union", None, {"operationType": "union", "preserveDuplicates": preserve,
                                                     "inputAliases": stale}), context(cols, cols, cols))
    assert result.isOk, result
    assert result.properties.relation_name == stale  # what the gem had before Prophecy resolves the ports

    port_ids = ["p0", "p1", "p2"]
    sources = [("seed", "out", "customers_2023"), ("formula", "out", "formula_1"), ("filter", "f_out", "filter_1")]
    ports = [NodePort(id=pid, slug=slug, schema=port_schema(*cols)) for pid, slug in zip(port_ids, stale)]
    migrated = Component(id="u", component="Union", metadata=SqlNodeMetadata(label="customers_all"),
                         ports=NodePorts(inputs=ports, outputs=[NodePort(id="o", slug="out")]),
                         properties=result.properties)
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
    stale_sql = render_code("duckdb", gem.apply(result.properties))
    assert "formula_1" not in stale_sql

"""DataCleansing gem version (Ram's gem versions; ORB-1352): a version-1 gem (no version saved) writes exactly the
original 19 positional arguments; a version-2 gem writes named arguments (escapeTextValue=true marks the named form); both shapes load back as
the same gem; opening a gem writes nothing; the dialog shows an old gem's settings as the redesigned choices.

golden_positional_apply.json holds the apply() text of the gem before the version, for the saved properties listed
there (generated from gems/DataCleansing.py at commit 0f3531e)."""
import dataclasses
import importlib.util
import json
import os
import sys

import pytest

pytest.importorskip("prophecy")
from prophecy.cb.sql.Component import BasicMacroProperties, Component, MacroParameter, NodePort, NodePorts, \
    SqlNodeMetadata
from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

HERE = os.path.dirname(os.path.abspath(__file__))
GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "DataCleansing.py")
SCHEMA = json.dumps([{"name": "id", "dataType": "integer"}, {"name": "name", "dataType": "string"},
                     {"name": "qty", "dataType": "integer"}, {"name": "d", "dataType": "date"},
                     {"name": "ts", "dataType": "timestamp"}])
ORIGINAL_PARAMETERS = [
    "relation_name", "schema", "modifyCase", "columnNames", "replaceNullTextFields", "replaceNullTextWith",
    "replaceNullForNumericFields", "replaceNullNumericWith", "trimWhiteSpace",
    "removeTabsLineBreaksAndDuplicateWhitespace", "allWhiteSpace", "cleanLetters", "cleanPunctuations", "cleanNumbers",
    "removeRowNullAllCols", "replaceNullDateFields", "replaceNullDateWith", "replaceNullTimeFields",
    "replaceNullTimeWith"]


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("data_cleansing_gem_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def gem(mod):
    return mod.DataCleansing()


def props(mod, **kw):
    return mod.DataCleansing.DataCleansingProperties(schema=SCHEMA, relation_name=["in0"], **kw)


def golden():
    return json.load(open(os.path.join(HERE, "golden_positional_apply.json")))


def reload(gem, code_params):
    return gem.loadProperties(BasicMacroProperties(macroName="DataCleansing", projectName="prophecy_basics",
                                                   parameters=[MacroParameter(n, v) for n, v in code_params]))


def positional_params(code):
    """The arguments of a positional call, named by position as the backend names them."""
    import ast
    source = "f(" + code[code.index("(") + 1:code.rindex(")")] + ")"
    values = [ast.get_source_segment(source, e) for e in ast.parse(source, mode="eval").body.args]
    return list(zip(ORIGINAL_PARAMETERS, values))


# ------------------------------------------------------------------------------------------ old gems

@pytest.mark.parametrize("case", sorted(golden()))
def test_gem_without_version_writes_the_original_positional_call(gem, mod, case):
    entry = golden()[case]
    assert gem.apply(props(mod, **entry["properties"])) == entry["code"]


@pytest.mark.parametrize("case", sorted(golden()))
def test_positional_code_loads_as_a_gem_without_version(gem, mod, case):
    entry = golden()[case]
    loaded = reload(gem, positional_params(entry["code"]))
    assert loaded._gemVersion is None
    for name in mod.DC_NEW_FIELDS:
        assert getattr(loaded, name) is None, name
    # and writes the same code again
    assert gem.apply(loaded) == entry["code"]


def test_unload_of_a_gem_without_version_is_the_original_parameter_list(gem, mod):
    unloaded = gem.unloadProperties(props(mod, columnNames=["name"]))
    assert [p.name for p in unloaded.parameters] == ORIGINAL_PARAMETERS


# ------------------------------------------------------------------------------------------ the named form

def test_gem_with_version_writes_named_arguments(gem, mod):
    code = gem.apply(props(mod, columnNames=["name"], replaceNullTextFields=True, replaceNullTextWith="O'Neil",
                           _gemVersion=2))
    assert code.startswith("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=")
    assert "escapeTextValue=true" in code
    assert "replaceNullTextWith='O\\'Neil'" in code
    # settings never set are not written
    assert "textEmptyMode" not in code and "input_relations" not in code


def test_a_new_setting_selects_the_named_form_even_without_version(gem, mod):
    code = gem.apply(props(mod, columnNames=["name"], removeHtmlTags=True))
    assert "escapeTextValue=true" in code and "removeHtmlTags=true" in code


def test_split_input_is_passed_as_input_relations(gem, mod):
    code = gem.apply(props(mod, cleanNewColumns=True, excludedColumns=["id"], _gemVersion=2,
                           _inputRelations=["ref('m__r1')"]))
    assert code.endswith("excludedColumns=['id'], input_relations=[ref('m__r1')]) }}")


def named_params(code):
    import ast
    inner = code[code.index("(") + 1:code.rindex(")")]
    call = ast.parse("f(" + inner + ")", mode="eval").body
    return [(k.arg, ast.get_source_segment("f(" + inner + ")", k.value)) for k in call.keywords]


def test_named_code_loads_back_as_the_same_gem_with_the_version(gem, mod):
    original = props(mod, columnNames=["name", "qty"], textEmptyMode="nullToCustom", replaceNullTextWith="a\\b'c",
                     numberEmptyMode="zeroToNull", removeInvisibleCharacters=True, cleanPunctuations=True,
                     punctuationToKeep="'-]", cleanNewColumns=True, excludedColumns=["id"],
                     removeColumnNullAllRows=True, _gemVersion=2)
    code = gem.apply(original)
    loaded = reload(gem, [p for p in named_params(code) if p[0] != "input_relations"])
    assert loaded._gemVersion == 2
    assert loaded == original
    assert gem.apply(loaded) == code


def test_unload_of_a_gem_with_version_is_the_named_list(gem, mod):
    unloaded = gem.unloadProperties(props(mod, columnNames=["name"], _gemVersion=2))
    names = [p.name for p in unloaded.parameters]
    assert names[:19] == ORIGINAL_PARAMETERS and names[19] == "escapeTextValue"


# ------------------------------------------------------------------------------------------ framework attributes

def test_static_attributes(gem, mod):
    attributes = gem.staticAttributesJson()
    # the version is the gem's `version` (read by the sandbox), not a static attribute
    assert mod.DataCleansing.version == 2
    assert "gemVersion" not in attributes
    fields = {f.name for f in dataclasses.fields(mod.DataCleansing.DataCleansingProperties)}
    assert set(attributes["newGemProperties"]) <= fields
    rule = gem.isDynamicOutput
    assert not rule.evaluate(dataclasses.asdict(props(mod, columnNames=["name"])))
    assert rule.evaluate(dataclasses.asdict(props(mod, cleanNewColumns=True)))
    assert rule.evaluate(dataclasses.asdict(props(mod, removeColumnNullAllRows=True)))


def test_new_fields_default_to_none(mod):
    defaults = mod.DataCleansing.DataCleansingProperties()
    for name in mod.DC_NEW_FIELDS + ["_gemVersion", "_inputRelations"]:
        assert getattr(defaults, name) is None, name


def test_opening_an_old_gem_writes_nothing(gem, mod):
    port_schema = json.dumps({"fields": [{"name": "name", "dataType": {"type": "string"}}]})
    old = props(mod, columnNames=["name"], replaceNullTextFields=True)
    comp = Component(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"),
                     ports=NodePorts(inputs=[NodePort(id="i", slug="in0", schema=port_schema)],
                                     outputs=[NodePort(id="o", slug="out")]), properties=old)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    out = gem.onChange(context, comp, comp).properties
    for name in mod.DC_NEW_FIELDS + ["_gemVersion"]:
        assert getattr(out, name) is None, name


# ------------------------------------------------------------------------------------------ effective modes / dialog

@pytest.mark.parametrize("kw, text, number", [
    (dict(), "leave", "leave"),
    (dict(replaceNullTextFields=True, replaceNullTextWith="", replaceNullForNumericFields=True,
          replaceNullNumericWith=0), "nullToBlank", "nullToZero"),
    (dict(replaceNullTextFields=True, replaceNullTextWith="NA", replaceNullForNumericFields=True,
          replaceNullNumericWith=-1), "nullToCustom", "nullToCustom"),
    (dict(replaceNullTextFields=True, textEmptyMode="blankToNull", numberEmptyMode="zeroToNull"),
     "blankToNull", "zeroToNull"),
])
def test_old_settings_read_as_the_redesigned_choices(mod, kw, text, number):
    p = props(mod, **kw)
    assert mod.dc_effective_text_mode(p) == text
    assert mod.dc_effective_number_mode(p) == number


def test_dialog_builds_with_generic_atoms_only(gem):
    text = json.dumps(gem.dialog().json())
    kinds = set()
    toggles = []

    def walk(node):
        if isinstance(node, dict):
            if "kind" in node:
                kinds.add(node["kind"])
                if node["kind"] == "Atoms.ToggleGroup":
                    toggles.append(node)
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)
    walk(json.loads(text))
    assert {"Atoms.ToggleGroup", "Atoms.Switch"} <= kinds
    assert not [k for k in kinds if k.startswith("Atoms.") and k not in {
        "Atoms.ToggleGroup", "Atoms.Switch", "Atoms.TextBox", "Atoms.NumberBox", "Atoms.SchemaColumnsDropdown",
        "Atoms.Title", "Atoms.NativeText"}], kinds
    # each single choice: a string binding, a default shown while unset, a tooltip on every segment
    for t in toggles:
        props = t["properties"]
        assert t["properties"].get("defaultValue") and props.get("title"), props
        assert "value" in json.dumps(t), t
        assert all(o["label"] and o["value"] and o["tooltip"] for o in props["options"]), props


@pytest.mark.parametrize("value, ok", [("1970-01-01 00:00:00", True), ("1970-01-01 00:00:00.0", True),
                                       ("1970-01-01", False), ("not a time", False)])
def test_time_value_accepts_both_stored_forms(gem, mod, value, ok):
    from prophecy.cb.sql.Component import Component as C
    p = props(mod, columnNames=["ts"], replaceNullTimeFields=True, replaceNullTimeWith=value)
    comp = C(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"), properties=p,
             ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    diagnostics = gem.validate(context, comp)
    time_errors = [d for d in diagnostics if "replaceNullTimeFields" in str(getattr(d, "property", d))]
    assert (not time_errors) == ok


@pytest.mark.parametrize("value, ok", [(-1, True), (0, True), (2.5, True), (None, False), ("abc", False)])
def test_custom_number_must_be_numeric(gem, mod, value, ok):
    from prophecy.cb.sql.Component import Component as C
    p = props(mod, columnNames=["qty"], numberEmptyMode="nullToCustom", replaceNullNumericWith=value, _gemVersion=2)
    comp = C(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"), properties=p,
             ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    diagnostics = gem.validate(context, comp)
    number_errors = [d for d in diagnostics if "replaceNullNumericWith" in str(getattr(d, "property", d))]
    assert (not number_errors) == ok


# ------------------------------------------------------------------------------------------ version steps

def test_migrate_up_keeps_a_version_1_gems_properties(gem):
    saved = {"columnNames": ["name"], "replaceNullTextFields": True, "replaceNullTextWith": "NA", "schema": SCHEMA}
    assert gem.migrateUp(saved, 1) == saved


def test_migrate_down_drops_the_version_2_settings(gem, mod):
    saved = {"columnNames": ["name"], "textEmptyMode": "nullToBlank", "removeHtmlTags": True, "trimWhiteSpace": True}
    down = gem.migrateDown(saved, 2)
    assert down == {"columnNames": ["name"], "trimWhiteSpace": True}
    assert not set(down) & set(mod.DC_NEW_FIELDS)


def test_version_1_passed_explicitly_is_still_positional(gem, mod):
    old = props(mod, columnNames=["name"], replaceNullTextFields=True)
    assert gem.apply(dataclasses.replace(old, _gemVersion=1)) == gem.apply(old)
    assert "escapeTextValue" in gem.apply(dataclasses.replace(old, _gemVersion=2))

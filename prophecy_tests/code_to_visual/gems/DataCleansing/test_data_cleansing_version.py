"""DataCleansing redesign, gem version 2. A saved gem without a version is version 1: with none of the redesign's
settings set it writes exactly the original 19 positional arguments; with any of them set (gems saved before the
version existed) it writes named arguments. A version 2 gem always writes named arguments (escapeTextValue=true marks
the named form), and moving from version 1 to 2 keeps every setting. Both shapes load back as the same gem; opening a
gem writes nothing; the dialog shows an old gem's settings as the redesigned choices.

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

try:
    from prophecy.cb.ui.uispec import CleanEmptyValues, ColumnSelector, Hint  # noqa: F401
    HAS_REDESIGN_ATOMS = True
except ImportError:
    HAS_REDESIGN_ATOMS = False
# The redesigned dialog needs ComponentBuilderPython 1.8.88.dev4 (its atoms; the static attributes arrived in 1.8.88);
# older versions get the legacy dialog (the gem must still load there).
needs_cbp_1_8_88 = pytest.mark.skipif(not HAS_REDESIGN_ATOMS,
                                      reason="needs ComponentBuilderPython 1.8.88.dev4 (dialog atoms, static attributes)")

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
    for name in mod.DC_NEW_FIELDS:
        assert getattr(loaded, name) is None, name
    # and writes the same code again
    assert gem.apply(loaded) == entry["code"]


def test_unload_of_a_gem_without_version_is_the_original_parameter_list(gem, mod):
    unloaded = gem.unloadProperties(props(mod, columnNames=["name"]))
    assert [p.name for p in unloaded.parameters] == ORIGINAL_PARAMETERS


# ------------------------------------------------------------------------------------------ the named form

def test_gem_with_a_new_setting_writes_named_arguments(gem, mod):
    code = gem.apply(props(mod, columnNames=["name"], replaceNullTextFields=True, replaceNullTextWith="O'Neil",
                           removeInvisibleCharacters=False))
    assert code.startswith("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=")
    assert "escapeTextValue=true" in code
    assert "replaceNullTextWith='O\\'Neil'" in code
    # settings never set are not written
    assert "textEmptyMode" not in code and "input_relations" not in code


def test_a_new_setting_selects_the_named_form(gem, mod):
    code = gem.apply(props(mod, columnNames=["name"], removeHtmlTags=True))
    assert "escapeTextValue=true" in code and "removeHtmlTags=true" in code


def test_split_input_is_passed_as_input_relations(gem, mod):
    code = gem.apply(props(mod, columnNames=None, excludedColumns=["id"],
                           _inputRelations=["ref('m__r1')"]))
    assert code.endswith("excludedColumns=['id'], input_relations=[ref('m__r1')]) }}")


def named_params(code):
    import ast
    inner = code[code.index("(") + 1:code.rindex(")")]
    call = ast.parse("f(" + inner + ")", mode="eval").body
    return [(k.arg, ast.get_source_segment("f(" + inner + ")", k.value)) for k in call.keywords]


def test_named_code_loads_back_as_the_same_gem(gem, mod):
    original = props(mod, columnNames=None, textEmptyMode="nullToCustom", replaceNullTextWith="a\\b'c",
                     numberEmptyMode="zeroToNull", removeInvisibleCharacters=True, cleanPunctuations=True,
                     punctuationToKeep="'-]", excludedColumns=["id"],
                     removeColumnNullAllRows=True)
    code = gem.apply(original)
    loaded = reload(gem, [p for p in named_params(code) if p[0] != "input_relations"])
    assert loaded == original
    assert gem.apply(loaded) == code


@pytest.mark.parametrize("columns, excluded", [(["name", "qty"], None), (None, []), (None, ["id"])])
def test_column_selection_round_trips(gem, mod, columns, excluded):
    """Atoms.ColumnSelector's state: excludedColumns None cleans exactly columnNames; a list, even [], cleans every
    column but those, with columnNames None (the call writes columnNames=[])."""
    original = props(mod, columnNames=columns, excludedColumns=excluded, textEmptyMode="leave")
    code = gem.apply(original)
    params = dict(named_params(code))
    assert params["columnNames"] == str(columns or [])
    assert ("excludedColumns" in params) == (excluded is not None)
    loaded = reload(gem, list(named_params(code)))
    assert (loaded.columnNames, loaded.excludedColumns) == (columns, excluded)
    assert gem.apply(loaded) == code


def test_unload_of_a_redesigned_gem_is_the_named_list(gem, mod):
    unloaded = gem.unloadProperties(props(mod, columnNames=["name"], textEmptyMode="leave"))
    names = [p.name for p in unloaded.parameters]
    assert names[:19] == ORIGINAL_PARAMETERS and names[19] == "escapeTextValue"


# ------------------------------------------------------------------------------------------ framework attributes

@needs_cbp_1_8_88
def test_static_attributes(gem, mod):
    attributes = gem.staticAttributesJson()
    # version 2, sent by the sandbox from `version`; not CBP's gemVersion attribute, which the sandbox would also pass
    assert mod.DataCleansing.version == 2
    assert "gemVersion" not in attributes
    # version 1 to 2 keeps the settings (migrateUp); there is no way back down (no migrateDown)
    assert "migrateUp" in vars(mod.DataCleansing) and "migrateDown" not in vars(mod.DataCleansing)
    # a new gem starts with redesign settings, so it writes the named form
    assert set(attributes["newGemProperties"]) & set(mod.DC_NEW_FIELDS)
    fields = {f.name for f in dataclasses.fields(mod.DataCleansing.DataCleansingProperties)}
    assert set(attributes["newGemProperties"]) <= fields
    # "NULL to custom" values keep the old gem's defaults (NA, 0, 1970-01-01, 1970-01-01 00:00:00.0)
    assert not {"replaceNullTextWith", "replaceNullNumericWith", "replaceNullDateWith",
                "replaceNullTimeWith"} & set(attributes["newGemProperties"])
    defaults = props(mod)
    assert (defaults.replaceNullTextWith, defaults.replaceNullNumericWith, defaults.replaceNullTimeWith) == (
        "NA", 0, "1970-01-01 00:00:00.0")
    rule = gem.isDynamicOutput
    assert not rule.evaluate(dataclasses.asdict(props(mod, columnNames=["name"])))
    # every column but excludedColumns (a list, even an empty one) reads the input when the model runs
    assert rule.evaluate(dataclasses.asdict(props(mod, columnNames=None, excludedColumns=[])))
    assert rule.evaluate(dataclasses.asdict(props(mod, columnNames=None, excludedColumns=["id"])))
    assert rule.evaluate(dataclasses.asdict(props(mod, removeColumnNullAllRows=True)))


def test_new_fields_default_to_none(mod):
    defaults = mod.DataCleansing.DataCleansingProperties()
    for name in mod.DC_NEW_FIELDS + ["_inputRelations"]:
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
    for name in mod.DC_NEW_FIELDS:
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


@pytest.mark.skipif(HAS_REDESIGN_ATOMS, reason="the legacy dialog is for ComponentBuilderPython before 1.8.88.dev4")
def test_older_sdk_gets_the_legacy_dialog(gem):
    text = json.dumps(gem.dialog().json())
    assert "Atoms.ColumnSelector" not in text and "CleanEmptyValues" not in text


@needs_cbp_1_8_88
def test_dialog_is_the_frontend_spec(gem):
    """datacleansing_dialog.json: the frontend's final mock (dataCleansingSpec.ts, Dec 16) applied to the Dec 15
    dialog, ignoring element ids."""
    expected = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "datacleansing_dialog.json")))

    def without_ids(node):
        if isinstance(node, dict):
            return {k: without_ids(v) for k, v in node.items() if k != "id"}
        if isinstance(node, list):
            return [without_ids(v) for v in node]
        return node
    assert without_ids(gem.dialog().json()) == without_ids(expected)


@needs_cbp_1_8_88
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
    assert {"Atoms.ToggleGroup", "Atoms.Switch", "Atoms.ColumnSelector", "CleanEmptyValues"} <= kinds
    assert not [k for k in kinds if k.startswith("Atoms.") and k not in {
        "Atoms.ToggleGroup", "Atoms.Switch", "Atoms.TextBox", "Atoms.Title", "Atoms.NativeText", "Atoms.Hint",
        "Atoms.ColumnSelector"}], \
        kinds
    assert "Atoms.SchemaColumnsDropdown" not in kinds and "cleanNewColumns" not in text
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
    time_errors = [d for d in diagnostics if "replaceNullTimeWith" in str(getattr(d, "property", d))]
    assert (not time_errors) == ok


def _diagnostics(gem, p):
    from prophecy.cb.sql.Component import Component as C
    comp = C(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"), properties=p,
             ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    return gem.validate(context, comp)


# A wrong "Replace NULL with" date or timestamp is reported on the value box (so the dialog marks it) and
# the message names the value
@pytest.mark.parametrize("settings", [dict(dateEmptyMode="nullToCustom"), dict(replaceNullDateFields=True)])
def test_wrong_date_is_reported_on_the_value_box_and_named(gem, mod, settings):
    diagnostics = _diagnostics(gem, props(mod, columnNames=["d"], replaceNullDateWith="abc", **settings))
    date_errors = [d for d in diagnostics if d.path == "component.properties.replaceNullDateWith"]
    assert [d.message for d in date_errors] == ["'abc' is not a valid date. Enter it as YYYY-MM-DD, e.g. 1970-01-01."]
    assert not [d for d in diagnostics if d.path == "component.properties.replaceNullDateFields"]


@pytest.mark.parametrize("value", ["", None, "   "])
def test_empty_date_asks_for_one(gem, mod, value):
    diagnostics = _diagnostics(gem, props(mod, columnNames=["d"], dateEmptyMode="nullToCustom",
                                          replaceNullDateWith=value))
    assert [d.message for d in diagnostics if d.path == "component.properties.replaceNullDateWith"] == \
        ["Enter the date that replaces NULL, as YYYY-MM-DD (e.g. 1970-01-01)."]


@pytest.mark.parametrize("value, ok", [("1970-01-01", True), ("2024-02-29", True), ("2023-02-29", False),
                                       ("01/01/1970", False)])
def test_date_value(gem, mod, value, ok):
    diagnostics = _diagnostics(gem, props(mod, columnNames=["d"], dateEmptyMode="nullToCustom",
                                          replaceNullDateWith=value))
    assert (not [d for d in diagnostics if d.path == "component.properties.replaceNullDateWith"]) == ok


def test_wrong_timestamp_is_reported_on_the_value_box_and_named(gem, mod):
    diagnostics = _diagnostics(gem, props(mod, columnNames=["ts"], timeEmptyMode="nullToCustom",
                                          replaceNullTimeWith="noon"))
    assert [d.message for d in diagnostics if d.path == "component.properties.replaceNullTimeWith"] == \
        ["'noon' is not a valid timestamp. Enter it as YYYY-MM-DD HH:MM:SS, e.g. 1970-01-01 00:00:00."]


def test_a_long_wrong_value_is_shortened(gem, mod):
    diagnostics = _diagnostics(gem, props(mod, columnNames=["d"], dateEmptyMode="nullToCustom",
                                          replaceNullDateWith="x" * 100))
    message = [d.message for d in diagnostics if d.path == "component.properties.replaceNullDateWith"][0]
    assert message.startswith("'" + "x" * 40 + "…'") and "x" * 41 not in message


@pytest.mark.parametrize("value, ok", [(-1, True), (0, True), (2.5, True), (None, False), ("abc", False)])
def test_custom_number_must_be_numeric(gem, mod, value, ok):
    from prophecy.cb.sql.Component import Component as C
    p = props(mod, columnNames=["qty"], numberEmptyMode="nullToCustom", replaceNullNumericWith=value)
    comp = C(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"), properties=p,
             ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    diagnostics = gem.validate(context, comp)
    number_errors = [d for d in diagnostics if "replaceNullNumericWith" in str(getattr(d, "property", d))]
    assert (not number_errors) == ok


# ------------------------------------------------------------------------------------------ decimal replacement numbers

def test_replacement_number_is_a_float_property(mod):
    # The backend checks the dialog's value against this type: as int, a decimal such as 2.5 is rejected
    # ("Expected a 'Int' type, but 'DecimalKind' was encountered") and the change is lost.
    field = mod.DataCleansing.DataCleansingProperties.__dataclass_fields__["replaceNullNumericWith"]
    assert field.type in (float, "float")


def test_a_decimal_replacement_number_round_trips(gem, mod):
    original = props(mod, columnNames=["qty"], numberEmptyMode="nullToCustom", replaceNullNumericWith=2.5)
    code = gem.apply(original)
    assert "replaceNullNumericWith=2.5" in code
    loaded = reload(gem, [p for p in named_params(code) if p[0] != "input_relations"])
    assert loaded.replaceNullNumericWith == 2.5
    assert gem.apply(loaded) == code


@pytest.mark.parametrize("case", sorted(golden()))
def test_a_whole_number_read_as_float_writes_the_same_code(gem, mod, case):
    # A float property arrives from the backend as 0.0 or -1.0; the code keeps writing 0 and -1 as before.
    entry = golden()[case]
    properties = dict(entry["properties"])
    properties["replaceNullNumericWith"] = float(properties.get("replaceNullNumericWith", 0))
    assert gem.apply(props(mod, **properties)) == entry["code"]
    unloaded = gem.unloadProperties(props(mod, **properties))
    number = [p.value for p in unloaded.parameters if p.name == "replaceNullNumericWith"]
    assert number == [str(int(properties["replaceNullNumericWith"]))]


def test_a_whole_number_read_as_float_writes_the_same_named_code(gem, mod):
    as_int = props(mod, columnNames=["qty"], numberEmptyMode="nullToCustom", replaceNullNumericWith=-1)
    as_float = dataclasses.replace(as_int, replaceNullNumericWith=-1.0)
    assert gem.apply(as_float) == gem.apply(as_int)
    assert "replaceNullNumericWith=-1," in gem.apply(as_float)


# ------------------------------------------------------------------------------------------ the version picks the form

def test_apply_takes_the_saved_version(gem, mod):
    # the sandbox passes gemVersion only to an apply that declares it (missing means 1); an older Prophecy passes
    # nothing, so the default must be the version 1 rule
    import inspect
    parameter = inspect.signature(gem.apply).parameters["gemVersion"]
    assert parameter.default == 1


@pytest.mark.parametrize("case", sorted(golden()))
def test_version_1_gem_keeps_the_original_positional_call(gem, mod, case):
    entry = golden()[case]
    assert gem.apply(props(mod, **entry["properties"]), gemVersion=1) == entry["code"]
    assert gem.apply(props(mod, **entry["properties"]), gemVersion=None) == entry["code"]


@pytest.mark.parametrize("case", sorted(golden()))
def test_version_2_gem_always_writes_the_named_call(gem, mod, case):
    entry = golden()[case]
    code = gem.apply(props(mod, **entry["properties"]), gemVersion=2)
    params = dict(named_params(code))
    assert params["escapeTextValue"] == "true"
    assert [n for n, _ in named_params(code)][:19] == ORIGINAL_PARAMETERS
    # the same settings: no redesign setting is added by the version alone
    assert not set(params) & set(mod.DC_NEW_FIELDS)
    assert gem.apply(props(mod, **entry["properties"]), gemVersion=3) == code


def test_version_1_gem_with_a_redesign_setting_stays_named(gem, mod):
    # gems saved from 18 Dec, before the version existed: redesign settings, a named call, no version
    saved = props(mod, columnNames=["name"], replaceNullTextFields=True, removeHtmlTags=True)
    assert gem.apply(saved, gemVersion=1) == gem.apply(saved, gemVersion=2)
    assert "escapeTextValue=true" in gem.apply(saved, gemVersion=1)


def test_clearing_every_new_setting_keeps_the_named_call_at_version_2(gem, mod):
    old = props(mod, columnNames=["name"], replaceNullTextFields=True)
    named = gem.apply(dataclasses.replace(old, removeHtmlTags=True), gemVersion=2)
    assert "escapeTextValue=true" in named
    cleared = gem.apply(dataclasses.replace(old, removeHtmlTags=None), gemVersion=2)
    assert "escapeTextValue=true" in cleared and "removeHtmlTags" not in cleared
    # "New input columns" on, then off again: the dialog writes excludedColumns as null
    on = dataclasses.replace(old, excludedColumns=[], columnNames=None)
    assert "excludedColumns=[]" in gem.apply(on, gemVersion=2)
    off = dataclasses.replace(on, excludedColumns=None, columnNames=["name"])
    assert gem.apply(off, gemVersion=2) == cleared
    assert dict(named_params(cleared))["escapeTextValue"] == "true"


def test_migrating_from_version_1_keeps_every_setting(gem, mod):
    saved = dataclasses.asdict(props(mod, columnNames=["name"], replaceNullTextFields=True, cleanNumbers=True))
    saved_json = json.loads(json.dumps(saved))
    # the sandbox's migrate_version: migrateUp(properties, version) for each step, a dict each time
    migrated = saved_json
    for version in range(1, mod.DataCleansing.version):
        migrated = gem.migrateUp(migrated, version)
        assert isinstance(migrated, dict)
    assert migrated == saved_json
    assert migrated is not saved_json
    # only the generated code changes
    assert gem.apply(props(mod, **{k: v for k, v in migrated.items() if k not in ("schema", "relation_name")}),
                     gemVersion=2) == gem.apply(props(mod, columnNames=["name"], replaceNullTextFields=True,
                                                      cleanNumbers=True), gemVersion=2)


def test_named_call_with_only_the_original_settings(gem, mod):
    """What the agent writes over a gem: a named call with escapeTextValue and none of the redesign settings. The
    gem reads it with every redesign setting unset; the version decides the code it writes back."""
    v2_code = gem.apply(props(mod, columnNames=["name"], replaceNullTextFields=True), gemVersion=2)
    loaded = reload(gem, named_params(v2_code))
    for name in mod.DC_NEW_FIELDS:
        assert getattr(loaded, name) is None, name
    assert gem.apply(loaded, gemVersion=2) == v2_code
    # read back over a version 1 gem the call goes back to positional: only a version the backend keeps at 2 avoids it
    assert "escapeTextValue" not in gem.apply(loaded, gemVersion=1)


def test_unload_without_version_follows_the_settings(gem, mod):
    """unloadProperties (the _oldMacroProperties the backend keeps as the fallback macro call) called without a
    version (an older Prophecy) is the version 1 rule: no redesign setting set unloads as the original list."""
    plain = props(mod, columnNames=["name"])
    assert [p.name for p in gem.unloadProperties(plain).parameters] == ORIGINAL_PARAMETERS
    redesigned = props(mod, columnNames=["name"], removeHtmlTags=True)
    assert "escapeTextValue" in [p.name for p in gem.unloadProperties(redesigned).parameters]


@pytest.mark.parametrize("method", ["validate", "unloadProperties"])
def test_validate_and_unload_take_the_saved_version(gem, method):
    # like apply: the backend passes gemVersion to a method that declares it; missing means 1
    import inspect
    assert inspect.signature(getattr(gem, method)).parameters["gemVersion"].default == 1


def as_parameters(unloaded):
    return [(p.name, p.value) for p in unloaded.parameters]


@pytest.mark.parametrize("case", sorted(golden()))
def test_unload_at_version_1_is_unchanged(gem, mod, case):
    saved = props(mod, **golden()[case]["properties"])
    today = as_parameters(gem.unloadProperties(saved))
    assert [n for n, _ in today] == ORIGINAL_PARAMETERS
    assert as_parameters(gem.unloadProperties(saved, gemVersion=1)) == today
    assert as_parameters(gem.unloadProperties(saved, gemVersion=None)) == today


@pytest.mark.parametrize("case", sorted(golden()))
def test_unload_of_an_old_gem_migrated_to_version_2_is_the_named_call(gem, mod, case):
    saved = props(mod, **golden()[case]["properties"])
    unloaded = as_parameters(gem.unloadProperties(saved, gemVersion=2))
    # the same arguments apply writes at version 2, so the fallback call agrees with the code
    assert unloaded == named_params(gem.apply(saved, gemVersion=2))
    assert dict(unloaded)["escapeTextValue"] == "true"
    assert as_parameters(gem.unloadProperties(saved, gemVersion=3)) == unloaded


def validation_messages(gem, p, **kw):
    from prophecy.cb.sql.Component import Component as C
    comp = C(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"), properties=p,
             ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    return [(str(getattr(d, "path", "")), d.message) for d in gem.validate(context, comp, **kw)]


# old gems, no redesign setting: what validate says about them today (before validate read the version)
OLD_GEMS_NOT_CHECKED_TODAY = [
    # nothing picked: no column check on a version 1 gem
    dict(columnNames=[], replaceNullTextFields=True),
    # "nullToCustom" with an empty text value: no text value check on a version 1 gem
    dict(columnNames=["name"], replaceNullTextFields=True, replaceNullTextWith=""),
]


@pytest.mark.parametrize("kw", OLD_GEMS_NOT_CHECKED_TODAY)
def test_validate_at_version_1_is_unchanged(gem, mod, kw):
    today = validation_messages(gem, props(mod, **kw))
    assert not [m for _, m in today if "Select at least one column" in m]
    assert validation_messages(gem, props(mod, **kw), gemVersion=1) == today
    assert validation_messages(gem, props(mod, **kw), gemVersion=None) == today


def test_old_gem_migrated_to_version_2_gets_the_named_form_checks(gem, mod):
    nothing_picked = props(mod, columnNames=[], replaceNullTextFields=True)
    assert "Select at least one column to clean." in [m for _, m in
                                                      validation_messages(gem, nothing_picked, gemVersion=2)]
    picked = props(mod, columnNames=["name"], replaceNullTextFields=True)
    assert validation_messages(gem, picked, gemVersion=2) == validation_messages(gem, picked)


# ------------------------------------------------------------------------------------------ a newly dropped gem

def new_gem_props(gem, mod):
    """A gem dropped on the canvas, as the backend builds it: the dataclass defaults, then newGemProperties as JSON
    (Python None arrives as null, which the properties read back as None)."""
    new_gem = json.loads(json.dumps(mod.DC_NEW_GEM_PROPERTIES))
    return props(mod, **new_gem)


def test_new_gem_cleans_every_column_including_future_ones(gem, mod):
    p = new_gem_props(gem, mod)
    # "New input columns" on: excludedColumns a list (empty), columnNames unset
    assert p.excludedColumns == [] and p.columnNames is None
    assert json.loads(json.dumps(mod.DC_NEW_GEM_PROPERTIES))["columnNames"] is None


@needs_cbp_1_8_88
def test_new_gem_static_attributes_carry_the_column_default(gem, mod):
    new_gem = gem.staticAttributesJson()["newGemProperties"]
    assert new_gem["excludedColumns"] == [] and new_gem["columnNames"] is None
    # dynamic, with its input split into a table: the columns are read when the model runs
    assert gem.isDynamicOutput.evaluate(dataclasses.asdict(new_gem_props(gem, mod)))


def test_new_gem_writes_the_named_call_over_every_column(gem, mod):
    code = gem.apply(new_gem_props(gem, mod))
    params = dict(named_params(code))
    assert "escapeTextValue" in params
    assert params["columnNames"] == "[]" and params["excludedColumns"] == "[]"
    loaded = reload(gem, list(named_params(code)))
    assert (loaded.columnNames, loaded.excludedColumns) == (None, [])
    assert gem.apply(loaded) == code


def test_new_gem_validates_with_no_column_picked(gem, mod):
    from prophecy.cb.sql.Component import Component as C
    comp = C(id="g", component="DataCleansing", metadata=SqlNodeMetadata(label="clean"),
             properties=new_gem_props(gem, mod),
             ports=NodePorts(inputs=[NodePort(id="i", slug="in0")], outputs=[NodePort(id="o", slug="out")]))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="p", projectMacros=[],
                         dependencyProjectMacros={})
    def property_errors(c):
        return [d for d in gem.validate(context, c) if "component.properties" in str(getattr(d, "path", ""))]
    assert property_errors(comp) == []
    # the check is still there: a redesigned gem with nothing picked and no "New input columns" fails it
    picked_nothing = dataclasses.replace(comp.properties, excludedColumns=None, columnNames=None)
    assert any("Select at least one column" in d.message
               for d in property_errors(dataclasses.replace(comp, properties=picked_nothing)))


def test_saved_gem_without_excluded_columns_still_cleans_exactly_its_columns(gem, mod):
    old = props(mod, columnNames=["name"], replaceNullTextFields=True)
    assert old.excludedColumns is None
    code = gem.apply(old)
    assert "escapeTextValue" not in code and "excludedColumns" not in code
    assert not gem.isDynamicOutput.evaluate(dataclasses.asdict(old)) if HAS_REDESIGN_ATOMS else True

"""UnionByName: the missing-column mode survives reopening the code."""

SCHEMAS = """['[{"name": "id", "dataType": "integer"}]', '[{"name": "id", "dataType": "integer"}]']"""


def call(mode_argument=""):
    return "{{ prophecy_basics.UnionByName(['a', 'b'], " + SCHEMAS + mode_argument + ") }}"


def regenerated(mode):
    return call(f", '{mode}'")


def test_code_without_mode_reopens_with_the_macro_default(reopen):
    gem, props = reopen(call())
    assert props.missingColumnOps == "allowMissingColumns"
    assert gem.apply(props) == regenerated("allowMissingColumns")


def test_double_quoted_mode_reopens_without_quotes(reopen):
    gem, props = reopen(call(', "nameBasedUnionOperation"'))
    assert props.missingColumnOps == "nameBasedUnionOperation"
    assert gem.apply(props) == regenerated("nameBasedUnionOperation")


def test_single_quoted_mode_reopens_unchanged(reopen):
    gem, props = reopen(call(", 'nameBasedUnionOperation'"))
    assert props.missingColumnOps == "nameBasedUnionOperation"
    assert gem.apply(props) == regenerated("nameBasedUnionOperation")


def test_saved_state_with_null_mode_loads_the_default(project):
    from prophecy.cb.sql.Component import BasicMacroProperties, MacroParameter

    gem = project.gems[("prophecy_basics", "UnionByName")].instance
    props = gem.loadProperties(BasicMacroProperties(
        macroName=gem.name, projectName=gem.projectName,
        parameters=[MacroParameter("missingColumnOps", None)]))
    assert props.missingColumnOps == "allowMissingColumns"


def test_saved_state_keeps_each_mode(reopen, saved_state):
    for mode in ("allowMissingColumns", "nameBasedUnionOperation"):
        gem, props = reopen(call(f", '{mode}'"))
        assert saved_state.load(gem, saved_state.unload(gem, props)) == props

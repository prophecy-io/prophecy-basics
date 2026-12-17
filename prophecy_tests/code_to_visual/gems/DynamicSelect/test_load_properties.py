"""DynamicSelect: calls written by hand must reopen with the right form values."""
SCHEMA = '[{"name": "id", "dataType": "Integer"}]'


def _call(types, using="'SELECT_FIELD_TYPES'", expr=None):
    tail = f", {expr}" if expr is not None else ""
    return f"{{{{ prophecy_basics.DynamicSelect(['source'], {SCHEMA}, {types}, {using}{tail}) }}}}"


def test_call_without_custom_expression_loads(reopen):
    _, props = reopen(_call('["Integer"]'))
    assert props.customExpression == ""
    assert props.selectUsing == "SELECT_FIELD_TYPES"
    assert props.intTypeChecked and not props.strTypeChecked


def test_type_names_match_ignoring_case(reopen):
    _, props = reopen(_call("['string', ' INTEGER ']"))
    assert props.strTypeChecked and props.intTypeChecked
    assert not props.boolTypeChecked


def test_select_types_loads_as_select_field_types(reopen):
    _, props = reopen(_call('["String"]', "'SELECT_TYPES'", "''"))
    assert props.selectUsing == "SELECT_FIELD_TYPES"
    assert props.strTypeChecked


def test_unknown_select_using_loads_as_select_field_types(reopen):
    _, props = reopen(_call('["String"]', "'whatever'"))
    assert props.selectUsing == "SELECT_FIELD_TYPES"


def test_select_expr_is_kept(reopen):
    _, props = reopen(_call("[]", "'SELECT_EXPR'", "\"column_type = 'String'\""))
    assert props.selectUsing == "SELECT_EXPR"
    assert props.customExpression == "column_type = 'String'"


def test_generated_call_reopens_unchanged(reopen):
    code = _call('["String", "Integer"]', expr='""')
    gem, props = reopen(code)
    assert gem.apply(props).replace(", ", ",") == code.replace(", ", ",")
    assert props.strTypeChecked and props.intTypeChecked


def test_saved_state_round_trips(reopen, saved_state):
    gem, props = reopen(_call('["String", "Integer"]', expr='""'))
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


def test_missing_values_fall_back_to_defaults(reopen):
    from prophecy.cb.sql.Component import BasicMacroProperties, MacroParameter
    gem, _ = reopen(_call("[]"))
    props = gem.loadProperties(BasicMacroProperties(
        macroName=gem.name, projectName=gem.projectName,
        parameters=[MacroParameter("relation_name", '["source"]'), MacroParameter("schema", SCHEMA)]))
    assert props.targetTypes == "[]"
    assert props.selectUsing == "SELECT_FIELD_TYPES"
    assert props.customExpression == ""

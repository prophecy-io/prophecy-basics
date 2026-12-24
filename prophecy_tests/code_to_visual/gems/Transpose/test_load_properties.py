"""Transpose: loadProperties reads old and unusual saved calls.

Calls saved before customNames existed have 6 arguments, and hand-written code
may have only 5. Names that start or end with a quote character must come back
as written.
"""
from test_transpose_names import schema_analysis

OLD_6_ARGS = "{{ prophecy_basics.Transpose(['src'], ['id'], ['q1'], 'quarter', 'amount', ['id', 'q1']) }}"
OLD_5_ARGS = "{{ prophecy_basics.Transpose(['src'], ['id'], ['q1'], 'quarter', 'amount') }}"


def test_call_with_6_args_loads_with_custom_names_off(reopen):
    _, props = reopen(OLD_6_ARGS)
    assert (props.keyColumns, props.dataColumns) == (["id"], ["q1"])
    assert (props.nameColumn, props.valueColumn, props.customNames) == ("quarter", "amount", False)


def test_call_with_5_args_loads_with_custom_names_off(reopen):
    _, props = reopen(OLD_5_ARGS)
    assert (props.nameColumn, props.valueColumn, props.customNames) == ("quarter", "amount", False)
    assert props.schema in ("", None)


def test_old_call_ticks_the_box_after_schema_analysis(project, reopen):
    gem, props = reopen(OLD_6_ARGS)
    after = schema_analysis(project, props)
    assert (after.nameColumn, after.valueColumn, after.customNames) == ("quarter", "amount", True)


def test_call_without_name_and_value_columns_uses_defaults(reopen):
    _, props = reopen("{{ prophecy_basics.Transpose(['src'], ['id'], ['q1']) }}")
    assert (props.nameColumn, props.valueColumn, props.customNames) == ("Name", "Value", False)


def test_names_starting_and_ending_with_a_quote_keep_them(reopen):
    _, props = reopen(
        "{{ prophecy_basics.Transpose(['src'], ['id'], ['q1'], \"'quarter\", \"amount'\", ['id', 'q1'], true) }}")
    assert (props.nameColumn, props.valueColumn) == ("'quarter", "amount'")


def test_names_made_only_of_quotes_keep_them(reopen):
    _, props = reopen(
        "{{ prophecy_basics.Transpose(['src'], ['id'], ['q1'], \"''\", \"'\", ['id', 'q1'], true) }}")
    assert (props.nameColumn, props.valueColumn) == ("''", "'")


def test_unloaded_properties_with_apostrophes_load_back_unchanged(reopen):
    gem, props = reopen(
        "{{ prophecy_basics.Transpose(['src'], ['id'], [\"it's\", 'café'], \"o'k\", 'amount', ['id', \"it's\", 'café'], true) }}")
    assert gem.loadProperties(gem.unloadProperties(props)) == props

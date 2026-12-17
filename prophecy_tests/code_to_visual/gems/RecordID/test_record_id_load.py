"""RecordID: reopening the macro call must give back the settings it was written from."""

from dataclasses import replace

DEFAULT_CODE = (
    "{{ prophecy_basics.RecordID(['source'],'incremental_id','RecordID',"
    "'string',6,1000,'tableLevel','first_column',[],[]) }}"
)


def test_column_name_with_apostrophe_round_trips(reopen):
    code = (
        "{{ prophecy_basics.RecordID(['source'],'incremental_id','o\\'brien_id',"
        "'string',6,1000,'tableLevel','first_column',[],[]) }}"
    )
    gem, props = reopen(code)
    assert props.incremental_id_column_name == "o'brien_id"
    assert gem.apply(props) == code


def test_reopened_code_keeps_whole_numbers(reopen):
    gem, props = reopen(DEFAULT_CODE)
    assert props.incremental_id_size == 6 and isinstance(props.incremental_id_size, int)
    assert props.incremental_id_starting_val == 1000 and isinstance(props.incremental_id_starting_val, int)
    assert ",6,1000," in gem.apply(props)


def test_double_quoted_values_load_without_quotes(reopen):
    code = (
        "{{ prophecy_basics.RecordID(['source'],\"uuid\",\"RecordID\","
        "'string',6,1000,'tableLevel','first_column',[],[]) }}"
    )
    gem, props = reopen(code)
    assert props.method == "uuid"
    assert props.incremental_id_column_name == "RecordID"
    assert gem.apply(props) == (
        "{{ prophecy_basics.RecordID(['source'],'uuid','RecordID',"
        "'string',6,1000,'tableLevel','first_column',[],[]) }}"
    )


def test_call_without_trailing_settings_opens_with_defaults(reopen):
    gem, props = reopen("{{ prophecy_basics.RecordID(['source'],'incremental_id','row_id') }}")
    assert props.incremental_id_column_name == "row_id"
    assert (props.incremental_id_type, props.incremental_id_size, props.incremental_id_starting_val) == ("string", 6, 1000)
    assert (props.generationMethod, props.position) == ("tableLevel", "first_column")
    assert gem.apply(props) == (
        "{{ prophecy_basics.RecordID(['source'],'incremental_id','row_id',"
        "'string',6,1000,'tableLevel','first_column',[],[]) }}"
    )


def test_call_without_orders_opens(reopen):
    code = DEFAULT_CODE.replace(",[],[]) }}", ",[]) }}")
    gem, props = reopen(code)
    assert props.orders == []
    assert gem.apply(props) == DEFAULT_CODE


def test_empty_string_literal_stays_empty(reopen):
    gem, props = reopen(DEFAULT_CODE.replace("'first_column'", "''"))
    assert props.position == ""
    assert gem.apply(props) == DEFAULT_CODE.replace("'first_column'", "''")


def test_non_number_size_falls_back_to_default(reopen):
    for bad_size in ["'abc'", "True"]:
        gem, props = reopen(DEFAULT_CODE.replace(",6,", f",{bad_size},"))
        assert props.incremental_id_size == 6
        assert gem.apply(props) == DEFAULT_CODE


def test_saved_column_name_regenerates_the_call(reopen, saved_state):
    gem, props = reopen(DEFAULT_CODE)
    for name, written in [("row_id", "'row_id'"), ("o'brien_id", "'o\\'brien_id'")]:
        saved = saved_state.unload(gem, replace(props, incremental_id_column_name=name))
        reloaded = saved_state.load(gem, saved)
        assert reloaded.incremental_id_column_name == name
        assert gem.apply(reloaded) == DEFAULT_CODE.replace("'RecordID'", written)

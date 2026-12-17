"""RecordID: reopening the macro call must give back the settings it was written from."""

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
    _, props = reopen(code)
    assert props.method == "uuid"
    assert props.incremental_id_column_name == "RecordID"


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

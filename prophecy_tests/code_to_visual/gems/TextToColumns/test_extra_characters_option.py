"""TextToColumns: the Extra Characters option must store the value the macros treat as "leave extra".

The macros recognise 'Leave extra in last column'; the dropdown used to store
'leaveExtraCharLastCol', which the BigQuery, Snowflake and DuckDB macros read as truncate.
"""
CODE = ("{{ prophecy_basics.TextToColumns(['src'], 'v', ',', 'splitColumns', 2, "
        "'leaveExtraCharLastCol', 'root', 'generated', 'generated_column') }}")


def walk(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from walk(child)


def extra_characters_select(gem):
    selects = [node for node in walk(gem.dialog().json())
               if node.get("kind") == "Atoms.SelectBox"
               and node["properties"].get("value") == "${component.properties.leaveExtraCharLastCol}"]
    assert len(selects) == 1
    return selects[0]["properties"]


def test_dialog_option_value_matches_the_default(reopen):
    gem, _ = reopen(CODE)
    option_values = [o["value"] for o in extra_characters_select(gem)["options"]]
    assert option_values == [gem.TextToColumnsProperties().leaveExtraCharLastCol]


def test_saved_option_value_loads_as_the_selected_option(reopen):
    _, props = reopen(CODE)
    assert props.leaveExtraCharLastCol == "Leave extra in last column"


def test_label_value_still_loads_unchanged(reopen):
    _, props = reopen(CODE.replace("'leaveExtraCharLastCol'", "'Leave extra in last column'"))
    assert props.leaveExtraCharLastCol == "Leave extra in last column"

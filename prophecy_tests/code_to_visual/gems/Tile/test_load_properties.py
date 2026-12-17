"""Tile: scalar string parameters reload to the value the user typed, however many times the code is reopened."""
from dataclasses import replace

CALL = ("{{ prophecy_basics.Tile(['src'],'[]','equal_sum_tile','4','%s',[],[],'','no_output_column_smartTile',[],'','',[]) }}")


def test_apostrophe_in_a_column_name_loads_unescaped(reopen):
    _, props = reopen(CALL % "Feb\\' 24")
    assert props.sum_column_name == "Feb' 24"


def test_reopening_regenerates_the_identical_call(reopen):
    gem, props = reopen(CALL % "Feb\\' 24")
    assert gem.apply(props) == CALL % "Feb\\' 24"
    _, again = reopen(gem.apply(props))
    assert again.sum_column_name == "Feb' 24"


def test_plain_call_loads_unchanged(reopen):
    gem, props = reopen(CALL % "amount")
    assert props.sum_column_name == "amount"
    assert gem.apply(props) == CALL % "amount"


def test_saved_state_round_trips_raw_values(reopen, saved_state):
    gem, props = reopen(CALL % "amount")
    props = replace(
        props,
        schema='[{"name": "Feb\' 24", "dataType": "Double"}, {"name": "flag", "dataType": "Boolean"}]',
        sum_column_name="Feb' 24",
        manual_tile_column_name="back\\slash",
        number_of_tiles="4",
        manual_tiles_cutoff="100,500",
        tile_method="equal_sum_tile",
    )
    loaded = saved_state.load(gem, saved_state.unload(gem, props))
    fields = ["schema", "sum_column_name", "manual_tile_column_name", "number_of_tiles", "manual_tiles_cutoff", "tile_method"]
    assert [getattr(loaded, f) for f in fields] == [getattr(props, f) for f in fields]

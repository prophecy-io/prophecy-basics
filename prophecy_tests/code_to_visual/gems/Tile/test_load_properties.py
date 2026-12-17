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

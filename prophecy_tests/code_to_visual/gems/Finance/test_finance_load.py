"""Finance: values written by apply() come back exactly as typed, however often the code is reopened.

apply() writes every value as a single-quoted string literal that escapes \\ and ';
loadProperties must decode that literal instead of only stripping the quotes.
"""
TRAILING_BLANKS = ",".join(["''"] * 11)
CODE = ("{{ prophecy_basics.Finance(['src'],'FV','o\\'k','it\\'s','length(regexp_replace(x, \\'\\\\d\\', \\'\\'))',"
        "'pmt','pv','','0',''," + "'cast(d0 || \\'-01\\' as date),d1','cast(d0 || \\'-01\\' as date),d1',"
        + TRAILING_BLANKS + ") }}")


def test_reopened_values_are_decoded(reopen):
    _, props = reopen(CODE)
    assert props.outputColumn == "o'k"
    assert props.rateCol == "it's"
    assert props.nperCol == "length(regexp_replace(x, '\\d', ''))"


def test_list_entries_are_decoded_before_splitting(reopen):
    _, props = reopen(CODE)
    assert props.valueColumns == ["cast(d0 || '-01' as date)", "d1"]


def test_reopening_twice_gives_the_same_code(reopen):
    gem, props = reopen(CODE)
    once = gem.apply(props)
    _, props_again = reopen(once)
    assert props_again == props
    assert gem.apply(props_again) == once

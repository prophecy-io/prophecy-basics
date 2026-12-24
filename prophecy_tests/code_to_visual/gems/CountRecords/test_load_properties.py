"""CountRecords: the count method written in the call loads whatever quote style it uses."""
import pytest

def call(method):
    args = "['source'], ['name']" + (f", {method}" if method else "")
    return f"{{{{ prophecy_basics.CountRecords({args}) }}}}"


@pytest.mark.parametrize("method", ["'count_non_null_records'", '"count_non_null_records"'])
def test_quoted_method_loads_without_quotes(reopen, method):
    gem, props = reopen(call(method))
    assert props.count_method == "count_non_null_records"
    assert gem.apply(props) == "{{ prophecy_basics.CountRecords(['source'],['name'],'count_non_null_records') }}"


def test_missing_method_is_count_all_records(reopen):
    _, props = reopen(call(None))
    assert props.count_method == "count_all_records"

"""RunningTotal: the output prefix survives reopen and regenerate."""
from dataclasses import replace
from types import SimpleNamespace

import jinja2
import pytest

CALL = "{{{{ prophecy_basics.RunningTotal(['src'], [], ['amount'], {prefix}, []) }}}}"


def prefix_seen_by_dbt(code):
    capture_prefix = SimpleNamespace(RunningTotal=lambda relation, group, totals, prefix, order: prefix)
    return jinja2.Environment().from_string(code).render(prophecy_basics=capture_prefix)


@pytest.mark.parametrize("literal, expected", [
    ("'RunTot_'", "RunTot_"),
    ('"rt_"', "rt_"),
    ("'None'", "RunTot_"),
    ("''", "RunTot_"),
])
def test_prefix_literal_is_read(reopen, literal, expected):
    _, props = reopen(CALL.format(prefix=literal))
    assert props.outputPrefix == expected


@pytest.mark.parametrize("prefix", ["it's_", "a\\b_", "x\"y'z_"])
def test_special_characters_survive_reopen(reopen, prefix):
    gem, props = reopen(CALL.format(prefix="'RunTot_'"))
    code = gem.apply(replace(props, outputPrefix=prefix))
    assert prefix_seen_by_dbt(code) == prefix
    assert reopen(code)[1].outputPrefix == prefix


def test_ordinary_prefix_generates_the_same_code_as_before(reopen):
    gem, props = reopen(CALL.format(prefix="'rt_'"))
    assert gem.apply(props) == "{{ prophecy_basics.RunningTotal(['src'],[],['amount'],'rt_',[]) }}"

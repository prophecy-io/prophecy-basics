"""The table action must run only under dbt run/build/retry, never during parse, compile, docs, show or test."""
import pytest

from table_operations_helpers import TARGET, gem_of, props, render


@pytest.fixture
def drop_call(project):
    gem = gem_of(project)
    return gem.apply(props(gem, action="dropTable"))


@pytest.mark.parametrize("which", ["compile", "generate", "show", "test"])
def test_non_run_commands_do_not_run_the_statement(drop_call, which):
    assert render(drop_call, flags_which=which) == []


@pytest.mark.parametrize("which", ["run", "build", "retry"])
def test_run_commands_run_the_statement_once(drop_call, which):
    assert render(drop_call, flags_which=which) == [f"DROP TABLE {TARGET}"]


def test_parse_time_does_not_run_the_statement(drop_call):
    assert render(drop_call, flags_which="run", execute=False) == []

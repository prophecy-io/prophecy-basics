"""TableOperations: a call that would run nothing fails the build instead of returning a Failed row.

Covers the restore-method check, the "nothing to run" error and the explicit delete condition.
"""
import pytest

from table_operations_helpers import CompilerError, TARGET, diagnostics, errors, gem_of, props, render, run_sql


def test_restore_without_method_is_a_validation_error(project):
    gem = gem_of(project)
    p = props(gem, action="restoreTable", restoreVia="", restoreValue="3")
    assert diagnostics(gem, p) == [("properties.restoreVia", "Error")]


def test_restore_without_method_fails_when_rendered(project):
    gem = gem_of(project)
    p = props(gem, action="restoreTable", restoreVia="", restoreValue="3")
    with pytest.raises(CompilerError, match="restoreTable"):
        run_sql(gem, p)


def test_restore_by_version_still_renders(project):
    gem = gem_of(project)
    p = props(gem, action="restoreTable", restoreVia="restoreViaVersion", restoreValue="3")
    assert errors(gem, p) == []
    assert run_sql(gem, p) == f"RESTORE TABLE {TARGET} TO VERSION AS OF 3"


def test_unknown_action_raises():
    with pytest.raises(CompilerError, match="nothing to run for action 'explode'"):
        render("{{ prophecy_basics.TableOperations('main', 'sales', 'orders', 'explode') }}")


def test_blank_custom_ddl_raises(project):
    gem = gem_of(project)
    with pytest.raises(CompilerError, match="runDDL"):
        run_sql(gem, props(gem, action="runDDL", runDDL=""))


def test_delete_without_condition_argument_raises():
    with pytest.raises(CompilerError, match="needs a condition"):
        render("{{ prophecy_basics.TableOperations('main', 'sales', 'orders', 'deleteFromTable') }}")


def test_delete_with_blank_condition_raises(project):
    gem = gem_of(project)
    with pytest.raises(CompilerError, match="needs a condition"):
        run_sql(gem, props(gem, action="deleteFromTable", deleteCondition="   "))


def test_delete_with_true_deletes_every_row(project):
    gem = gem_of(project)
    assert run_sql(gem, props(gem, action="deleteFromTable", deleteCondition="true")) == f"DELETE FROM {TARGET} WHERE true"


def test_unknown_action_does_not_raise_at_parse_time():
    render("{{ prophecy_basics.TableOperations('main', 'sales', 'orders', 'explode') }}", execute=False)


def test_delete_without_condition_does_not_raise_at_parse_time():
    code = "{{ prophecy_basics.TableOperations('main', 'sales', 'orders', 'deleteFromTable') }}"
    render(code, execute=False)

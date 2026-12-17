"""TableOperations: validate() reports what the macro would fail or misbehave on.

Each action checks only its own fields, and a bad value gives one clear error instead of a crash.
"""
import pytest

from table_operations_helpers import diagnostics, errors, gem_of, props, run_sql, TARGET


@pytest.fixture
def gem(project):
    return gem_of(project)


def vacuum(gem, hours):
    return props(gem, action="vacuumTable", vaccumRetainNumHours=hours)


def messages(gem, p):
    from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    component = Component(id="c1", component="TableOperations", metadata=SqlNodeMetadata(label="TableOperations"),
                          ports=NodePorts(inputs=[], outputs=[]), properties=p)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [(d.path, d.message) for d in gem.validate(context, component)]


@pytest.mark.parametrize("hours", ["abc", "168.5"])
def test_vacuum_hours_that_are_not_whole_numbers_give_one_error(gem, hours):
    assert messages(gem, vacuum(gem, hours)) == [
        ("properties.vaccumRetainNumHours", "Retention hours must be a whole number")]


def test_vacuum_blank_hours_give_only_the_blank_error(gem):
    assert messages(gem, vacuum(gem, "")) == [
        ("properties.vaccumRetainNumHours", "Retention hours cannot be blank")]


def test_vacuum_hours_with_spaces_are_valid(gem):
    assert diagnostics(gem, vacuum(gem, " 200 ")) == []


def test_vacuum_below_168_still_errors(gem):
    assert errors(gem, vacuum(gem, "167")) == ["properties.vaccumRetainNumHours"]


def test_register_without_path_and_checkbox_off_points_at_the_checkbox(gem):
    p = props(gem, action="registerTableInCatalog", useExternalFilePath=False, path="")
    assert messages(gem, p) == [
        ("properties.useExternalFilePath", "Tick 'Use File Path' and enter the location of the files to register")]


def test_register_without_path_and_checkbox_on_asks_for_the_path(gem):
    p = props(gem, action="registerTableInCatalog", useExternalFilePath=True, path="  ")
    assert messages(gem, p) == [("properties.useExternalFilePath", "File path cannot be empty")]


def test_register_with_path_is_valid(gem):
    p = props(gem, action="registerTableInCatalog", useExternalFilePath=True, path="/mnt/data")
    assert diagnostics(gem, p) == []


@pytest.mark.parametrize("clause", ["", "   "])
def test_update_blank_set_clause_errors(gem, clause):
    p = props(gem, action="updateTable", updateSetClause=clause, updateCondition="id = 1")
    assert messages(gem, p) == [("properties.updateSetClause", "SET clause cannot be empty")]


@pytest.mark.parametrize("condition", ["", "   "])
def test_update_blank_condition_warns(gem, condition):
    p = props(gem, action="updateTable", updateSetClause="a = 1", updateCondition=condition)
    assert diagnostics(gem, p) == [("properties.updateCondition", "Warning")]


def test_update_whitespace_condition_renders_no_where(gem):
    p = props(gem, action="updateTable", updateSetClause="a = 1", updateCondition="   ")
    assert run_sql(gem, p) == f"UPDATE {TARGET} SET a = 1"


def test_update_with_condition_renders_where(gem):
    p = props(gem, action="updateTable", updateSetClause="a = 1", updateCondition="id = 1")
    assert run_sql(gem, p) == f"UPDATE {TARGET} SET a = 1 WHERE id = 1"


def test_optimise_leftovers_on_vacuum_give_no_errors(gem):
    p = props(gem, action="vacuumTable", useOptimiseWhere=True, optimiseWhere="",
              useOptimiseZOrder=True, optimiseZOrderColumns=[])
    assert diagnostics(gem, p) == []


def test_optimise_blank_where_still_errors(gem):
    p = props(gem, action="optimiseTable", useOptimiseWhere=True, optimiseWhere=" ")
    assert errors(gem, p) == ["properties.optimiseWhere"]


def test_optimise_without_zorder_columns_still_errors(gem):
    p = props(gem, action="optimiseTable", useOptimiseZOrder=True, optimiseZOrderColumns=[])
    assert errors(gem, p) == ["properties.optimiseZOrderColumns"]


def restore_version(gem, value):
    return props(gem, action="restoreTable", restoreVia="restoreViaVersion", restoreValue=value)


def test_restore_version_zero_is_valid(gem):
    assert diagnostics(gem, restore_version(gem, "0")) == []


def test_restore_negative_version_errors(gem):
    assert messages(gem, restore_version(gem, "-1")) == [
        ("properties.restoreValue", "Restore version must be 0 or greater")]

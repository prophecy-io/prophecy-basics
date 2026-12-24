"""TableOperations: text fields reach the SQL exactly as typed.

apply() escapes backslash and quote so jinja and Databricks decode the literal back to the user's text;
reopening code (new or written by the old apply()) gives the same form values.
"""
import sys

import pytest

from table_operations_helpers import TARGET, gem_of, props, render, run_sql

TEXT_FIELDS = ["catalog", "database", "tableName", "path", "restoreValue", "deleteCondition",
               "updateSetClause", "updateCondition", "runDDL", "optimiseWhere"]
TRICKY_VALUES = ["a\\b", "ends\\", "\\'", "it's", "note rlike '\\\\d+'"]
OLD_CODE = ("{{ prophecy_basics.TableOperations('main', 'sales', 'orders', 'deleteFromTable', '', false, '', false, '', "
            "false, '', '', '', 'note rlike \\'\\\\d+\\' and note != \\'it\\'\\'s\\'', '', '', '') }}")


def delete_sql(project, condition):
    gem = gem_of(project)
    return run_sql(gem, props(gem, action="deleteFromTable", deleteCondition=condition))


def test_regex_backslash_reaches_run_query_unchanged(project):
    assert delete_sql(project, "note rlike '\\\\d+'") == f"DELETE FROM {TARGET} WHERE note rlike '\\\\d+'"


def test_value_ending_in_backslash_renders(project):
    assert delete_sql(project, "path = 'C:\\") == f"DELETE FROM {TARGET} WHERE path = 'C:\\"


def test_escaped_quote_reaches_run_query_unchanged(project):
    assert delete_sql(project, "name = 'it\\'s'") == f"DELETE FROM {TARGET} WHERE name = 'it\\'s'"


@pytest.mark.parametrize("field", TEXT_FIELDS)
@pytest.mark.parametrize("value", TRICKY_VALUES)
def test_value_survives_apply_and_reopen(project, reopen, field, value):
    gem = gem_of(project)
    _, back = reopen(gem.apply(props(gem, **{field: value})))
    assert getattr(back, field) == value


def test_old_code_reopens_with_the_same_condition_and_code(project, reopen):
    gem, back = reopen(OLD_CODE)
    assert back.deleteCondition == "note rlike '\\d+' and note != 'it''s'"
    assert gem.apply(back) == OLD_CODE
    assert render(OLD_CODE) == render(gem.apply(back))


def test_old_code_with_unescaped_backslash_keeps_its_value(project, reopen):
    old = OLD_CODE.replace("\\\\d", "\\d")
    gem, back = reopen(old)
    assert back.deleteCondition == "note rlike '\\d+' and note != 'it''s'"
    assert render(old) == render(gem.apply(back))


def test_zorder_column_with_quote_renders(project):
    gem = gem_of(project)
    sql = run_sql(gem, props(gem, action="optimiseTable", useOptimiseZOrder=True,
                             optimiseZOrderColumns=[sys.modules[type(gem).__module__].StringColName(colName="it's")]))
    assert sql == f"OPTIMIZE {TARGET} ZORDER BY (it's)"


def test_register_path_is_escaped_for_databricks(project):
    gem = gem_of(project)
    sql = run_sql(gem, props(gem, action="registerTableInCatalog", useExternalFilePath=True, path="dbfs:/data/it's\\x"))
    assert sql == f"CREATE TABLE {TARGET} USING DELTA LOCATION 'dbfs:/data/it\\'s\\\\x'"


def test_default_optimise_where_unloads_as_blank(project):
    gem = gem_of(project)
    unloaded = gem.unloadProperties(props(gem, optimiseWhere=None))
    assert {p.name: p.value for p in unloaded.parameters}["optimiseWhere"] == ""


def test_hand_written_double_quoted_condition_keeps_its_value(project, reopen):
    code = OLD_CODE.replace(r"'note rlike \'\\d+\' and note != \'it\'\'s\''", r'"note rlike \'\\d+\' and note = \"x\""')
    gem, back = reopen(code)
    assert back.deleteCondition == 'note rlike \'\\d+\' and note = "x"'
    assert render(code) == render(gem.apply(back))


def test_old_code_with_newline_escape_keeps_its_value(project, reopen):
    code = OLD_CODE.replace(r"'note rlike \'\\d+\' and note != \'it\'\'s\''", r"'note = \'a\nb\''")
    gem, back = reopen(code)
    assert back.deleteCondition == "note = 'a\nb'"
    assert render(code) == render(gem.apply(back))

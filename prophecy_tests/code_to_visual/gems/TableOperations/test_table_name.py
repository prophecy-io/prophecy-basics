"""TableOperations: the target table name and the form's checks on it.

A blank or unticked catalog gives a two-part name, name parts are quoted safely,
and every action that names a table needs its database and table (runDDL only
when its text uses {table_name}).
"""
import pytest

from table_operations_helpers import TARGET, errors, gem_of, props, render, run_sql

TWO_PART = "`sales`.`orders`"
CATALOG_ERROR = ["properties.catalog"]
NAME_ERRORS = ["properties.database", "properties.tableName"]

VALID_ACTIONS = {
    "vacuumTable": dict(vaccumRetainNumHours="168"),
    "optimiseTable": {},
    "restoreTable": dict(restoreVia="restoreViaVersion", restoreValue="3"),
    "deleteFromTable": dict(deleteCondition="id = 1"),
    "updateTable": dict(updateSetClause="a = 1", updateCondition="id = 1"),
    "dropTable": {},
    "registerTableInCatalog": dict(useExternalFilePath=True, path="dbfs:/x"),
    "fsckRepairTable": {},
}


def drop_call(catalog, database="sales", table="orders"):
    return (f"{{{{ prophecy_basics.TableOperations('{catalog}', '{database}', '{table}', 'dropTable', '', false, '', "
            "false, '', false, '', '', '', 'true', '', '', '') }}")


def test_drop_without_catalog_is_two_part(project):
    gem = gem_of(project)
    sql = run_sql(gem, props(gem, action="dropTable", isCatalogEnabled=False, catalog=""))
    assert sql == f"DROP TABLE {TWO_PART}"


def test_whitespace_catalog_is_two_part():
    assert render(drop_call("   ")) == [f"DROP TABLE {TWO_PART}"]


def test_catalog_text_with_box_unticked_is_not_written(project):
    gem = gem_of(project)
    code = gem.apply(props(gem, action="dropTable", isCatalogEnabled=False, catalog="main"))
    assert code.startswith("{{ prophecy_basics.TableOperations('', 'sales', 'orders',")
    assert render(code) == [f"DROP TABLE {TWO_PART}"]


def test_unticked_catalog_reopens_unticked(project, reopen):
    gem = gem_of(project)
    code = gem.apply(props(gem, action="dropTable", isCatalogEnabled=False, catalog="main"))
    _, back = reopen(code)
    assert back.isCatalogEnabled is False


def test_catalog_in_call_reopens_ticked(project, reopen):
    _, back = reopen(drop_call("main"))
    assert (back.isCatalogEnabled, back.catalog) == (True, "main")


def test_backtick_in_names_is_doubled():
    assert render(drop_call("a`b", "d`b", "t`b")) == ["DROP TABLE `a``b`.`d``b`.`t``b`"]


@pytest.mark.parametrize("action", VALID_ACTIONS)
def test_complete_action_is_valid(project, action):
    gem = gem_of(project)
    assert errors(gem, props(gem, action=action, **VALID_ACTIONS[action])) == []


@pytest.mark.parametrize("action", VALID_ACTIONS)
def test_blank_database_and_table_are_errors(project, action):
    gem = gem_of(project)
    p = props(gem, action=action, database="  ", tableName="", **VALID_ACTIONS[action])
    assert errors(gem, p) == NAME_ERRORS


@pytest.mark.parametrize("action", VALID_ACTIONS)
def test_enabled_blank_catalog_is_an_error(project, action):
    gem = gem_of(project)
    p = props(gem, action=action, catalog=" ", **VALID_ACTIONS[action])
    assert errors(gem, p) == CATALOG_ERROR


def test_run_ddl_with_full_table_name_needs_no_table(project):
    gem = gem_of(project)
    p = props(gem, action="runDDL", runDDL="ALTER TABLE a.b.c ADD COLUMN x INT", database="", tableName="",
              isCatalogEnabled=False, catalog="")
    assert errors(gem, p) == []


def test_run_ddl_with_placeholder_needs_database_and_table(project):
    gem = gem_of(project)
    p = props(gem, action="runDDL", runDDL="ALTER TABLE {table_name} ADD COLUMN x INT", database="", tableName="")
    assert errors(gem, p) == NAME_ERRORS


def test_unknown_action_does_not_ask_for_table_names(project):
    gem = gem_of(project)
    assert errors(gem, props(gem, action="", database="", tableName="")) == []


def test_table_name_with_backtick_is_doubled(project):
    gem = gem_of(project)
    sql = run_sql(gem, props(gem, action="dropTable", tableName="or`ders"))
    assert sql == "DROP TABLE `main`.`sales`.`or``ders`"

"""RecordID: validate() checks sort rows and group-by columns only when the form shows them."""
import sys

import code_to_visual_runner as c2v

FIELDS = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in ["id", "city"]])
GROUP_BY = "properties.groupByColumnNames"
SORT_ROW = "properties.orders[0].expression.expression"
ID_NAME = "properties.incremental_id_column_name"
EMPTY_SORT_ROW = ("", "asc")


def errors(project, path, orders=(), **props):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "RecordID")]
    module = sys.modules[type(gem.instance).__module__]
    rules = [module.OrderByRule(module.ColumnExpr(expression, "sql"), sort_type)
             for expression, sort_type in orders]
    after = c2v.run_onchange(gem, gem.instance.RecordIDProperties(orders=rules, **props),
                             FIELDS, ["src"])
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="RecordID", metadata=SqlNodeMetadata(label="RecordID"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=after)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [d.message for d in gem.instance.validate(context, component) if d.path == path]


def test_table_level_ignores_leftover_group_column(project):
    assert errors(project, GROUP_BY, method="incremental_id", generationMethod="tableLevel",
                  groupByColumnNames=["gone"]) == []


def test_uuid_ignores_leftover_empty_sort_row(project):
    assert errors(project, SORT_ROW, orders=[EMPTY_SORT_ROW], method="uuid") == []


def test_group_level_missing_group_column_is_an_error(project):
    assert errors(project, GROUP_BY, method="incremental_id", generationMethod="groupLevel",
                  groupByColumnNames=["gone"]) == ["Group-by column(s) not found in input schema: gone"]


def test_group_level_empty_sort_row_is_an_error(project):
    assert errors(project, SORT_ROW, orders=[EMPTY_SORT_ROW], method="incremental_id",
                  generationMethod="groupLevel", groupByColumnNames=["city"]) == [
        "Sort row 1 has no expression. Enter an expression or delete the row."]


def test_group_level_with_existing_columns_and_filled_sort_row_is_fine(project):
    orders = [("id", "desc")]
    props = dict(method="incremental_id", generationMethod="groupLevel", groupByColumnNames=["city"])
    assert errors(project, GROUP_BY, orders=orders, **props) == []
    assert errors(project, SORT_ROW, orders=orders, **props) == []


def test_empty_column_name_is_an_error_in_any_mode(project):
    for method in ["incremental_id", "uuid"]:
        assert errors(project, ID_NAME, method=method, incremental_id_column_name=" ") == [
            "Column name for the generated Record ID must not be empty."]

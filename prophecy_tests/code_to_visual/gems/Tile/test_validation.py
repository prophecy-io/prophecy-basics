import code_to_visual_runner as c2v

FIELDS = c2v.port_fields([
    {"name": "id", "dataType": "Integer"},
    {"name": "city", "dataType": "String"},
    {"name": "amount", "dataType": "Double"},
    {"name": "big", "dataType": "Long"},
    {"name": "price", "dataType": "Decimal"},
])


def diagnostics(project, fields=FIELDS, **props):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "Tile")]
    after = c2v.run_onchange(gem, gem.instance.TileProperties(**props), fields, ["src"])
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": fields}))
    component = Component(id="c1", component="Tile", metadata=SqlNodeMetadata(label="Tile"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=after)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [d for d in gem.instance.validate(context, component) if d.path.startswith("component.properties")]


def messages(project, path, fields=FIELDS, **props):
    return [d.message for d in diagnostics(project, fields, **props) if d.path == path]


def all_errors(project, **props):
    return [(d.path, d.message) for d in diagnostics(project, **props) if str(d.severity).endswith("Error")]


VALID = {
    "equal_sum_tile": dict(tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name="amount"),
    "equal_records_tile": dict(tile_method="equal_records_tile", number_of_tiles="4"),
    "smart_tile": dict(tile_method="smart_tile", smart_tile_column_name="price"),
    "unique_value_tile": dict(tile_method="unique_value_tile", unique_value_column_name=["city"]),
    "manual_tile": dict(tile_method="manual_tile", manual_tile_column_name="id", manual_tiles_cutoff="10,20"),
}


def test_valid_config_has_no_errors_for_every_method(project):
    for method, props in VALID.items():
        assert all_errors(project, **props) == [], method


def test_column_name_is_matched_exactly_not_as_substring(project):
    got = messages(project, "component.properties.unique_value_column_name",
                   tile_method="unique_value_tile", unique_value_column_name=["cit"])
    assert got == ["These columns are not in the input: cit. Remove them or reconnect the input."]


def test_missing_group_by_column_is_an_error(project):
    got = messages(project, "component.properties.groupby_column_names",
                   tile_method="equal_records_tile", number_of_tiles="4", groupby_column_names=["nope"])
    assert got == ["These columns are not in the input: nope. Remove them or reconnect the input."]


def test_missing_do_not_split_column_is_an_error(project):
    got = messages(project, "component.properties.donot_split_tile_column_names",
                   tile_method="equal_records_tile", number_of_tiles="4", donot_split_tile_column_names=["nope"])
    assert got == ["These columns are not in the input: nope. Remove them or reconnect the input."]


def test_manual_tile_ignores_hidden_group_by(project):
    assert all_errors(project, **VALID["manual_tile"], groupby_column_names=["nope"]) == []


def test_long_sum_column_is_numeric(project):
    assert all_errors(project, tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name="big") == []


def test_decimal_smart_column_is_numeric(project):
    assert all_errors(project, tile_method="smart_tile", smart_tile_column_name="price") == []


def test_string_sum_column_gets_one_numeric_error(project):
    got = messages(project, "component.properties.sum_column_name",
                   tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name="city")
    assert got == ["The sum column must be numeric; 'city' is String."]


def test_empty_sum_column_gets_exactly_one_error(project):
    got = messages(project, "component.properties.sum_column_name",
                   tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name="")
    assert got == ["Select the column to sum."]


def test_missing_sum_column_gets_one_not_in_input_error(project):
    got = messages(project, "component.properties.sum_column_name",
                   tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name="nope")
    assert got == ["Column 'nope' is not in the input. Choose another column."]


def test_input_column_named_like_a_generated_column_is_an_error(project):
    fields = FIELDS + c2v.port_fields([{"name": "tile_num", "dataType": "Integer"}])
    got = messages(project, "component.properties.tile_method", fields=fields,
                   tile_method="equal_records_tile", number_of_tiles="4")
    assert got == ["The input already has a column named tile_num, which this tiling method adds. "
                   "Rename it before this gem."]


def test_input_column_used_only_by_another_method_is_fine(project):
    fields = FIELDS + c2v.port_fields([{"name": "total_sum", "dataType": "Integer"}])
    got = messages(project, "component.properties.tile_method", fields=fields,
                   tile_method="equal_records_tile", number_of_tiles="4")
    assert got == []


def test_unknown_method_is_an_error(project):
    got = messages(project, "component.properties.tile_method", tile_method="bogus")
    assert got == ["Choose a tiling method."]


def test_column_names_are_matched_case_insensitively(project):
    assert all_errors(project, tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name="AMOUNT") == []


def test_group_by_names_are_matched_case_insensitively(project):
    assert all_errors(project, tile_method="unique_value_tile", unique_value_column_name=["city"],
                      groupby_column_names=["CITY"]) == []


def test_input_column_named_like_a_generated_column_in_unique_tile_is_an_error(project):
    fields = FIELDS + c2v.port_fields([{"name": "Tile_SequenceNum", "dataType": "Integer"}])
    got = messages(project, "component.properties.tile_method", fields=fields,
                   tile_method="unique_value_tile", unique_value_column_name=["city"])
    assert got == ["The input already has a column named Tile_SequenceNum, which this tiling method adds. "
                   "Rename it before this gem."]


def test_none_sum_column_is_treated_as_empty(project):
    got = messages(project, "component.properties.sum_column_name",
                   tile_method="equal_sum_tile", number_of_tiles="4", sum_column_name=None)
    assert got == ["Select the column to sum."]

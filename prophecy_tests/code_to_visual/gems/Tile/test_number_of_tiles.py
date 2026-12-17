import code_to_visual_runner as c2v
import pytest

FIELDS = c2v.port_fields([{"name": "amount", "dataType": "Integer"}])
PATH = "component.properties.number_of_tiles"
MESSAGE = "Enter the number of tiles as a whole number, 1 or more."


def number_of_tiles_errors(project, tile_method, number_of_tiles):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph
    gem = project.gems[("prophecy_basics", "Tile")]
    props = gem.instance.TileProperties(
        tile_method=tile_method, number_of_tiles=number_of_tiles, sum_column_name="amount")
    after = c2v.run_onchange(gem, props, FIELDS, ["src"])
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="Tile", metadata=SqlNodeMetadata(label="Tile"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=after)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [d.message for d in gem.instance.validate(context, component) if d.path == PATH]


@pytest.mark.parametrize("tile_method", ["equal_sum_tile", "equal_records_tile"])
@pytest.mark.parametrize("number_of_tiles", ["0", "", "-1", "٤", "2.5", "abc"])
def test_invalid_number_of_tiles_is_rejected(project, tile_method, number_of_tiles):
    assert number_of_tiles_errors(project, tile_method, number_of_tiles) == [MESSAGE]


@pytest.mark.parametrize("tile_method", ["equal_sum_tile", "equal_records_tile"])
@pytest.mark.parametrize("number_of_tiles", ["1", "4", " 4 "])
def test_valid_number_of_tiles_is_accepted(project, tile_method, number_of_tiles):
    assert number_of_tiles_errors(project, tile_method, number_of_tiles) == []

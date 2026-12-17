"""JSONParse: the output port description follows the flatten mode."""
import json
from dataclasses import replace

import code_to_visual_runner as c2v

CODE = ("{{ prophecy_basics.JSONParse(['src'], 'json_col', 'parseFromSampleRecord', "
        "'{\"a\": 1}', '') }}")
FIELDS = c2v.port_fields([{"name": "id", "dataType": "Integer"}, {"name": "json_col", "dataType": "String"}])


def output_description(project, props):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "JSONParse")]
    inport = NodePort(id="in0", slug="in0", schema=json.dumps({"fields": FIELDS}))
    state = Component(id="c1", component="JSONParse", metadata=SqlNodeMetadata(label="JSONParse"),
                      ports=NodePorts(inputs=[inport], outputs=[NodePort(id="out0", slug="out0")]),
                      properties=props)
    context = SqlContext(
        graph=SqlGraph(connections=[NodeConnection(id="conn0", source="node0", sourcePort="out0",
                                                   target="c1", targetPort="in0")],
                       nodes={"node0": SqlNodeMetadata(label="src")}),
        projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})
    return gem.instance.onChange(context, state, state).ports.outputs[0].description


def test_vertical_mode_describes_the_flattened_column(project, reopen):
    _, props = reopen(CODE)
    props = replace(props, flatten_method="vertical_flatten", verticalColumnName="json_col")
    assert output_description(project, props) == "JSON in json_col flattened into rows"


def test_vertical_mode_without_a_column(project, reopen):
    _, props = reopen(CODE)
    props = replace(props, flatten_method="vertical_flatten", verticalColumnName="", columnName="")
    assert output_description(project, props) == "Flattened JSON rows"


def test_horizontal_mode_keeps_its_description(project, reopen):
    _, props = reopen(CODE)
    assert output_description(project, props) == "JSON in json_col parsed into json_col_parsed"

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "gems"))
from ToDo import ToDo
from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph, NodeConnection


def _graph(ports):
    inputs, nodes, connections = [], {}, []
    for i, (slug, upstream) in enumerate(ports):
        inputs.append(NodePort(id=f"p{i}", slug=slug, schema='{"fields": []}'))
        nodes[f"n{i}"] = SqlNodeMetadata(label=upstream)
        connections.append(NodeConnection(id=f"c{i}", source=f"n{i}", sourcePort="out0",
                                          target="todo", targetPort=f"p{i}"))
    state = Component(id="todo", component="ToDo", metadata=SqlNodeMetadata(label="ToDo_1"),
                      ports=NodePorts(inputs=inputs, outputs=[]),
                      properties=ToDo.ToDoProperties(diag_message="m"))
    context = SqlContext(graph=SqlGraph(connections=connections, nodes=nodes), projectName="p",
                         projectMacros=[], dependencyProjectMacros={})
    return state, context


PORTS = [("in0", "Join_26_inner"), ("Filter_23_out1", "Filter_23"), ("in2", "Select_5")]


def test_an_empty_message_falls_back_to_no_diagnostic_provided():
    call = ToDo().apply(ToDo.ToDoProperties(diag_message=None))
    assert "No diagnostic provided." in call


def test_update_input_port_slug_names_the_inputs_like_on_change():
    state, context = _graph(PORTS)
    gem = ToDo()
    expected = ["Join_26_inner", "Filter_23_out1", "Select_5"]
    assert gem.onChange(context, state, state).properties.relation_name == expected
    assert gem.updateInputPortSlug(state, context).properties.relation_name == expected

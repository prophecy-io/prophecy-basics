"""Transpose: updateInputPortSlug fills schema and relation_name the way onChange does."""
import json

import code_to_visual_runner as c2v

CODE = ("{{ prophecy_basics.Transpose(['src'], ['id'], ['q1', 'q2'], 'Name', 'Value', "
        "['id', 'q1', 'q2'], false) }}")
FIELDS = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in ["id", "q1", "q2"]])


def test_update_input_port_slug_sets_schema_and_relation_name_like_on_change(project, reopen):
    from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem, props = reopen(CODE)
    port = NodePort(id="in0", slug="in0", schema=json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="Transpose", metadata=SqlNodeMetadata(label="Transpose"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=props)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})

    from_slug = gem.updateInputPortSlug(component, context).properties
    from_change = gem.onChange(context, component, component).properties

    assert json.loads(from_slug.schema) == [
        {"name": "id", "dataType": "Integer"},
        {"name": "q1", "dataType": "Integer"},
        {"name": "q2", "dataType": "Integer"},
    ]
    assert from_slug.relation_name == gem.get_relation_names(component, context)
    assert (from_slug.schema, from_slug.relation_name) == (from_change.schema, from_change.relation_name)


def test_update_input_port_slug_and_on_change_both_reject_an_empty_schema(project, reopen):
    import pytest
    from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem, props = reopen(CODE)
    port = NodePort(id="in0", slug="in0", schema="")
    component = Component(id="c1", component="Transpose", metadata=SqlNodeMetadata(label="Transpose"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=props)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})

    with pytest.raises(ValueError, match="input schema is empty"):
        gem.updateInputPortSlug(component, context)
    with pytest.raises(ValueError, match="input schema is empty"):
        gem.onChange(context, component, component)

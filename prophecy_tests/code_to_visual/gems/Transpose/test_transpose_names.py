"""Transpose: names written in the code survive schema analysis.

The macro uses nameColumn/valueColumn whatever customNames says, so code with
custom names and customNames=false must keep its names; the form ticks the box.
Unticking the box in the form still resets the names to Name/Value.
"""
from dataclasses import replace

import code_to_visual_runner as c2v

CODE = ("{{ prophecy_basics.Transpose(['src'], ['id'], ['q1', 'q2'], 'quarter', 'amount', "
        "['id', 'region', 'q1', 'q2', 'q3'], false) }}")
DEFAULT_CODE = CODE.replace("'quarter', 'amount'", "'Name', 'Value'")
FIELDS = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in ["id", "region", "q1", "q2", "q3"]])


def schema_analysis(project, props):
    return c2v.run_onchange(project.gems[("prophecy_basics", "Transpose")], props, FIELDS, ["src"])


def test_custom_names_with_flag_false_are_kept(project, reopen):
    gem, props = reopen(CODE)
    after = schema_analysis(project, props)
    assert (after.nameColumn, after.valueColumn, after.customNames) == ("quarter", "amount", True)
    assert "'quarter','amount'" in gem.apply(after)


def test_default_names_keep_flag_false(project, reopen):
    _, props = reopen(DEFAULT_CODE)
    after = schema_analysis(project, props)
    assert (after.nameColumn, after.valueColumn, after.customNames) == ("Name", "Value", False)


def test_unticking_the_box_resets_names(project, reopen):
    from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem, props = reopen(CODE)
    ticked = replace(props, customNames=True)
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))

    def component(p):
        return Component(id="c1", component="Transpose", metadata=SqlNodeMetadata(label="Transpose"),
                         ports=NodePorts(inputs=[port], outputs=[]), properties=p)

    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    after = gem.onChange(context, component(ticked), component(replace(ticked, customNames=False))).properties
    assert (after.nameColumn, after.valueColumn, after.customNames) == ("Name", "Value", False)

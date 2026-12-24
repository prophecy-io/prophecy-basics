"""DataEncoderDecoder: validate flags a method the gem does not offer."""
import json
from dataclasses import replace

import pytest

from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

import code_to_visual_runner as c2v

FIELDS = c2v.port_fields([{"name": "payload", "dataType": "String"}])


def method_diagnostics(reopen, method):
    gem, props = reopen("{{ prophecy_basics.DataEncoderDecoder(['src'], ['payload'], '', 'base64', 'UTF-8', "
                        "'', '', 'GCM', '', '', '', '', 'Prefix', 'inplace_substitute', 'new_') }}")
    port = NodePort(id="in0", slug="in0", schema=json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="DataEncoderDecoder", metadata=SqlNodeMetadata(label="DataEncoderDecoder"),
                          ports=NodePorts(inputs=[port], outputs=[]),
                          properties=replace(props, enc_dec_method=method, schema=json.dumps(FIELDS)))
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [d for d in gem.validate(context, component) if d.path == "component.properties.enc_dec_method"]


@pytest.mark.parametrize("method", ["aes_decrypt", "try_aes_decrypt", "base65"])
def test_method_not_in_the_list_is_flagged(reopen, method):
    diagnostics = method_diagnostics(reopen, method)
    assert [d.message for d in diagnostics] == [f"Method '{method}' is not available. Choose one of the methods in the list."]


@pytest.mark.parametrize("method", ["base64", "unbase64", "hex", "unhex", "encode", "decode"])
def test_listed_method_is_not_flagged(reopen, method):
    assert method_diagnostics(reopen, method) == []

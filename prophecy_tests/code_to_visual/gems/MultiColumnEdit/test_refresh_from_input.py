"""MultiColumnEdit: onChange and updateInputPortSlug set the same schema and relation_name from the input port."""
import json
from types import SimpleNamespace

import pytest

SCHEMA = json.dumps({"fields": [
    {"name": "a", "dataType": {"type": "string"}},
    {"name": "b", "dataType": {"type": "integer"}},
]})


class StubComponent:
    def __init__(self, properties, slug):
        self.properties = properties
        self.ports = SimpleNamespace(
            inputs=[SimpleNamespace(id="p0", slug=slug, schema=SCHEMA)], outputs=[])

    def bindProperties(self, properties):
        return StubComponent(properties, self.ports.inputs[0].slug)


@pytest.fixture
def gem(project):
    return project.gems[("prophecy_basics", "MultiColumnEdit")].instance


@pytest.fixture
def component(gem):
    return StubComponent(gem.MultiColumnEditProperties(), slug="orders")


@pytest.fixture
def context():
    return SimpleNamespace(graph=SimpleNamespace(connections=[], nodes={}))


def test_both_entry_points_set_schema_and_relation_name(gem, component, context):
    changed = gem.onChange(context, component, component)
    reslugged = gem.updateInputPortSlug(component, context)

    assert changed.properties.schema == reslugged.properties.schema
    assert changed.properties.relation_name == reslugged.properties.relation_name
    assert json.loads(changed.properties.schema) == [
        {"name": "a", "dataType": "string"}, {"name": "b", "dataType": "integer"}]
    assert changed.properties.relation_name == ["orders"]


def test_both_entry_points_reject_an_empty_input_schema(gem, component, context):
    component.ports.inputs[0].schema = ""
    with pytest.raises(ValueError):
        gem.onChange(context, component, component)
    with pytest.raises(ValueError):
        gem.updateInputPortSlug(component, context)

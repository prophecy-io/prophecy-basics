"""DataMasking: validation errors point at the field the user has to fix."""
import json
from dataclasses import replace
from types import SimpleNamespace

CODE = ("{{ prophecy_basics.DataMasking(['source'],['email'],'id','md5','','','','','256',"
        "'prefix_suffix_substitute','Suffix','masked_','') }}")
SCHEMA = json.dumps([{"name": "id"}, {"name": "email"}])
CONTEXT = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")


def messages_by_path(gem, props):
    component = SimpleNamespace(properties=replace(props, schema=SCHEMA))
    return {d.path: d.message for d in gem.validate(CONTEXT, component)}


def test_empty_prefix_suffix_text_is_reported_on_the_text_field(reopen):
    gem, props = reopen(CODE)
    errors = messages_by_path(gem, replace(props, prefix_suffix_added=""))
    assert "Enter the prefix/suffix value" in errors["component.properties.prefix_suffix_added"]
    assert "component.properties.prefix_suffix_option" not in errors


def test_empty_bit_length_is_reported_on_the_bit_length_field(reopen):
    gem, props = reopen(CODE)
    errors = messages_by_path(gem, replace(props, masking_method="sha2", sha2_bit_length=""))
    assert "bit length" in errors["component.properties.sha2_bit_length"]
    assert "component.properties.masking_method" not in errors

"""Regex: the gem module imports and generates the macro call it always did."""
import json
from dataclasses import replace

CODE = ("{{ prophecy_basics.Regex(['source'], [], '[]', 'text', '[0-9]+', 'replace', true, false, '#', "
        "false, 'splitColumns', 3, 'dropExtraWithoutWarning', 'tok', 'm', false, '_r') }}")
SCHEMA = json.dumps([{"name": "id"}, {"name": "text"}])


def test_apply_generates_the_macro_call(reopen):
    gem, props = reopen(CODE)
    assert gem.apply(replace(props, schema=SCHEMA)) == (
        "{{ prophecy_basics.Regex(['source'],[],'[{\"name\": \"id\"}, {\"name\": \"text\"}]',"
        "'text','[0-9]+','replace',true,false,'#',false,'splitColumns',3,'dropExtraWithoutWarning',"
        "'tok','m',false,'_r') }}")

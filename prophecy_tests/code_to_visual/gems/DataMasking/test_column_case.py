"""DataMasking: a column picked as `Email` is the schema's `email`, so it must not stay in the remaining columns."""
import json
from dataclasses import replace
from types import SimpleNamespace

from jinja2 import Environment

CODE = "{{ prophecy_basics.DataMasking(['source'],['Email'],'id, email, name','md5','','','','','','','','','') }}"
SCHEMA = json.dumps([{"name": "id"}, {"name": "email"}, {"name": "name"}])


def test_column_picked_with_other_case_is_masked_under_the_schema_spelling(reopen):
    gem, props = reopen(CODE)
    received = []
    Environment().from_string(gem.apply(replace(props, schema=SCHEMA, column_names=["Email"]))).render(
        prophecy_basics=SimpleNamespace(DataMasking=lambda *args: received.append(args) or ""))
    assert (received[0][1], received[0][2]) == (["email"], "id, name")


def test_exact_name_wins_when_the_schema_has_both_spellings(reopen):
    gem, props = reopen(CODE)
    received = []
    schema = json.dumps([{"name": "id"}, {"name": "Email"}, {"name": "email"}])
    Environment().from_string(gem.apply(replace(props, schema=schema, column_names=["email", "Email"]))).render(
        prophecy_basics=SimpleNamespace(DataMasking=lambda *args: received.append(args) or ""))
    assert (received[0][1], received[0][2]) == (["email", "Email"], "id")

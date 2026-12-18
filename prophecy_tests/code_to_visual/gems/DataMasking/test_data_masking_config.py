"""DataMasking: the bit length and prefix/suffix select boxes can hold a config reference (`{{ var('x') }}`)."""
import json
from dataclasses import replace
from types import SimpleNamespace

from jinja2 import Environment

CODE = ("{{ prophecy_basics.DataMasking(['source'],['email'],'id','md5','','','','',var('sha2_bits'),"
        "'prefix_suffix_substitute',var('affix'),'masked_','') }}")
SCHEMA = json.dumps([{"name": "id"}, {"name": "email"}])


def test_reopened_code_keeps_the_config_references(reopen):
    _, props = reopen(CODE)
    assert (props.sha2_bit_length, props.prefix_suffix_option) == ("{{ var('sha2_bits') }}", "{{ var('affix') }}")


def test_saved_state_keeps_the_config_references(reopen, saved_state):
    gem, props = reopen(CODE)
    props = replace(props, schema=SCHEMA)
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


def test_generated_code_passes_the_dbt_values_to_the_macro(reopen):
    gem, props = reopen(CODE)
    received = []
    Environment().from_string(gem.apply(replace(props, schema=SCHEMA))).render(
        prophecy_basics=SimpleNamespace(DataMasking=lambda *args: received.append(args) or ""),
        var={"sha2_bits": "512", "affix": "Suffix"}.get)
    assert (received[0][8], received[0][10]) == ("512", "Suffix")


def test_dialog_offers_config_for_the_bit_length_and_prefix_suffix(reopen):
    gem, _ = reopen(CODE)
    assert json.dumps(gem.dialog().json()).count('"allowConfig": true') == 4


def test_saved_state_keeps_apostrophes_and_backslashes(reopen, saved_state):
    gem, props = reopen(CODE)
    props = replace(props, schema=SCHEMA, prefix_suffix_added="o'", other_char_substitute="\\",
                    combined_hash_column_name="row's hash", upper_char_substitute="'abc'")
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props

"""DataEncoderDecoder: string settings survive generating the code and reopening it."""
import json
from dataclasses import replace

import pytest

CODE = ("{{ prophecy_basics.DataEncoderDecoder(['source'],['id'],'name','base64','UTF-8',"
        "'','','GCM','','','','','Prefix','inplace_substitute','new_') }}")
SCHEMA = json.dumps([{"name": "id"}, {"name": "name"}])


def apply_then_reopen(reopen, **changes):
    gem, props = reopen(CODE)
    return reopen(gem.apply(replace(props, schema=SCHEMA, **changes)))[1]


@pytest.mark.parametrize("setting, value", [
    ("prefix_suffix_added", "o'"),
    ("prefix_suffix_added", "x\\y"),
    ("aes_enc_dec_secretScope_key", "sc'ope"),
])
def test_value_with_a_quote_or_backslash_comes_back_unchanged(reopen, setting, value):
    assert getattr(apply_then_reopen(reopen, **{setting: value}), setting) == value


def test_backslash_does_not_double_on_every_reopen(reopen):
    first = apply_then_reopen(reopen, prefix_suffix_added="x\\y")
    assert apply_then_reopen(reopen, prefix_suffix_added=first.prefix_suffix_added).prefix_suffix_added == "x\\y"


def test_missing_setting_loads_as_its_default(reopen, saved_state):
    gem, props = reopen(CODE)
    values = saved_state.unload(gem, props)
    del values["aes_enc_dec_mode"]
    del values["enc_dec_method"]
    loaded = saved_state.load(gem, values)
    assert (loaded.aes_enc_dec_mode, loaded.enc_dec_method) == ("GCM", "")


def test_value_saved_without_quotes_still_loads(reopen, saved_state):
    gem, props = reopen(CODE)
    values = saved_state.unload(gem, props)
    values["enc_dec_method"] = "hex"
    values["prefix_suffix_added"] = "'old_'"
    loaded = saved_state.load(gem, values)
    assert (loaded.enc_dec_method, loaded.prefix_suffix_added) == ("hex", "old_")

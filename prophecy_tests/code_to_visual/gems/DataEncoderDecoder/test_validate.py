"""DataEncoderDecoder: editor errors for configurations the macro cannot run or that silently clobber columns."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

SCHEMA = json.dumps([{"name": "name"}, {"name": "email"}])
VALID = dict(
    schema=SCHEMA,
    column_names=["name"],
    enc_dec_method="aes_encrypt",
    aes_enc_dec_mode="GCM",
    aes_enc_dec_secretScope_key="scope",
    aes_enc_dec_secretKey_key="key",
)


@pytest.fixture
def validate(monkeypatch):
    from prophecy.cb.sql.MacroBuilderBase import MacroSpec
    from gems.DataEncoderDecoder import DataEncoderDecoder

    monkeypatch.setattr(MacroSpec, "validate", lambda self, context, component: [])
    gem = DataEncoderDecoder()

    def _validate(**overrides):
        props = replace(gem.DataEncoderDecoderProperties(), **{**VALID, **overrides})
        return [(d.path, d.message) for d in gem.validate(None, SimpleNamespace(properties=props))]

    return _validate


def prefix_suffix(**overrides):
    return dict(new_column_add_method="prefix_suffix_substitute", **overrides)


def test_valid_configuration_has_no_errors(validate):
    assert validate() == []


def test_valid_prefix_configuration_has_no_errors(validate):
    assert validate(**prefix_suffix(prefix_suffix_option="Prefix", prefix_suffix_added="enc_")) == []


def test_prefix_suffix_option_must_be_prefix_or_suffix(validate):
    errors = validate(**prefix_suffix(prefix_suffix_option=""))
    assert [p for p, _ in errors] == ["component.properties.prefix_suffix_option"]


@pytest.mark.parametrize("added", ["", "   "])
def test_prefix_suffix_text_must_not_be_blank(validate, added):
    errors = validate(**prefix_suffix(prefix_suffix_added=added))
    assert [p for p, _ in errors] == ["component.properties.prefix_suffix_added"]


def test_column_listed_twice_is_an_error(validate):
    errors = validate(column_names=["name", "name"])
    assert errors == [("component.properties.column_names", "Column 'name' is selected more than once.")]


def test_generated_name_that_exists_in_the_input_is_an_error(validate):
    errors = validate(schema=json.dumps([{"name": "name"}, {"name": "ENC_name"}]),
                      **prefix_suffix(prefix_suffix_added="enc_"))
    assert errors == [("component.properties.prefix_suffix_added",
                       "The prefix/suffix creates column 'enc_name', which already exists. "
                       "Choose a different prefix/suffix.")]


def test_suffix_that_exists_in_the_input_is_an_error(validate):
    errors = validate(schema=json.dumps([{"name": "name"}, {"name": "name_enc"}]),
                      **prefix_suffix(prefix_suffix_option="Suffix", prefix_suffix_added="_enc"))
    assert [p for p, _ in errors] == ["component.properties.prefix_suffix_added"]


def test_two_generated_names_that_are_equal_are_an_error(validate):
    errors = validate(schema=json.dumps([{"name": "a"}, {"name": "A"}]), column_names=["a", "A"],
                      **prefix_suffix(prefix_suffix_added="enc_"))
    assert "component.properties.prefix_suffix_added" in [p for p, _ in errors]


@pytest.mark.parametrize("field", ["aes_enc_dec_secretScope_key", "aes_enc_dec_secretKey_key"])
def test_blank_secret_scope_or_key_is_an_error(validate, field):
    assert [p for p, _ in validate(**{field: "  "})] == [f"component.properties.{field}"]


def test_iv_is_not_allowed_with_ecb(validate):
    errors = validate(aes_enc_dec_mode="ECB", aes_enc_dec_secretScope_iv="s", aes_enc_dec_secretKey_iv="k")
    assert [p for p, _ in errors] == ["component.properties.aes_enc_dec_secretScope_iv"]


@pytest.mark.parametrize("mode", ["ECB", "CBC"])
def test_aad_is_only_allowed_with_gcm(validate, mode):
    errors = validate(aes_enc_dec_mode=mode, aes_enc_dec_secretScope_aad="s", aes_enc_dec_secretKey_aad="k")
    assert [p for p, _ in errors] == ["component.properties.aes_enc_dec_secretScope_aad"]


def test_iv_and_aad_are_allowed_with_gcm(validate):
    assert validate(aes_enc_dec_secretScope_iv="s", aes_enc_dec_secretKey_iv="k",
                    aes_enc_dec_secretScope_aad="s", aes_enc_dec_secretKey_aad="k") == []


def test_messages_read_plainly(validate):
    assert validate(column_names=[]) == [
        ("component.properties.column_names", "Select at least one column from the input port dataset dropdown")]
    assert validate(column_names=["a", "b"]) == [
        ("component.properties.column_names", "Selected columns a, b are not present in the input schema.")]


@pytest.mark.parametrize("scope, key, field", [
    ("  ", "k", "aes_enc_dec_secretScope_iv"),
    ("s", "  ", "aes_enc_dec_secretKey_iv"),
    ("  ", "k", "aes_enc_dec_secretScope_aad"),
])
def test_blank_half_of_an_iv_or_aad_pair_is_an_error(validate, scope, key, field):
    pair = "iv" if field.endswith("_iv") else "aad"
    errors = validate(**{f"aes_enc_dec_secretScope_{pair}": scope, f"aes_enc_dec_secretKey_{pair}": key})
    assert [p for p, _ in errors] == [f"component.properties.{field}"]

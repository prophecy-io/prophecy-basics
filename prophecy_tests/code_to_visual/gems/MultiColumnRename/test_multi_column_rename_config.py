"""MultiColumnRename: the column list and the prefix/suffix select box can hold a config reference (`{{ var('x') }}`).

Each test runs with the installed CBP and with an older CBP, which has no
`SchemaColumnsDropdown.withAllowConfig`. On an older CBP the column list keeps a config as a one-item list,
because the backends that send an older CBP cannot read a string in a List[str] property.
"""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from jinja2 import Environment

CODE = ("{{ prophecy_basics.MultiColumnRename(['source'],var('rename_columns'),'editPrefixSuffix',"
        "['first_name', 'age'],var('edit_type'),'new_',\"\") }}")
COLUMNS = "{{ var('rename_columns') }}"
SCHEMA = json.dumps([{"name": "first_name"}, {"name": "age"}])


@pytest.fixture(params=["installed_cbp", "older_cbp"])
def cbp(request, monkeypatch):
    from prophecy.cb.ui.uispec import SchemaColumnsDropdown
    if request.param == "installed_cbp" and not hasattr(SchemaColumnsDropdown, "withAllowConfig"):
        pytest.skip("the installed CBP is older than 1.8.86")
    if request.param == "older_cbp":
        monkeypatch.delattr(SchemaColumnsDropdown, "withAllowConfig", raising=False)
    # The column list as the gem stores a config on this CBP
    return SimpleNamespace(columns=COLUMNS if request.param == "installed_cbp" else [COLUMNS],
                           dropdown_config=request.param == "installed_cbp")


def macro_args(gem, props):
    received = []
    Environment().from_string(gem.apply(props)).render(
        prophecy_basics=SimpleNamespace(MultiColumnRename=lambda *args: received.append(args) or ""),
        var={"rename_columns": ["age"], "edit_type": "Prefix"}.get)
    return received[0]


def test_reopened_code_keeps_the_config_references(reopen, cbp):
    _, props = reopen(CODE)
    assert (props.columnNames, props.editType) == (cbp.columns, "{{ var('edit_type') }}")


def test_saved_state_keeps_the_config_references(reopen, saved_state, cbp):
    gem, props = reopen(CODE)
    props = replace(props, schema=SCHEMA)
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


@pytest.mark.parametrize("columns", [COLUMNS, [COLUMNS]], ids=["form_string", "backend_wrapped_list"])
def test_generated_code_passes_the_dbt_values_to_the_macro(reopen, cbp, columns):
    gem, props = reopen(CODE)
    args = macro_args(gem, replace(props, schema=SCHEMA, columnNames=columns))
    assert (args[1], args[4]) == (["age"], "Prefix")
    assert reopen(gem.apply(replace(props, schema=SCHEMA, columnNames=columns)))[1].columnNames == cbp.columns


def test_a_config_from_the_backend_is_stored_in_the_form_shape(reopen, cbp):
    gem, _ = reopen(CODE)
    assert gem._stored_columns([COLUMNS]) == gem._stored_columns(COLUMNS) == cbp.columns
    assert gem._stored_columns(["age"]) == ["age"]
    # Only a whole {{ ... }} value is a config reference
    assert gem._columns_config(["{{ var('x') }} age"]) is None


def test_config_columns_are_not_checked_against_the_schema(reopen, cbp):
    gem, props = reopen(CODE)
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")
    component = SimpleNamespace(properties=replace(props, schema=SCHEMA))
    assert not any("not present in input schema" in d.message for d in gem.validate(context, component))


def test_dialog_offers_config_where_the_cbp_supports_it(reopen, cbp):
    gem, _ = reopen(CODE)
    # The prefix/suffix select box always; the column dropdown from CBP 1.8.86
    assert json.dumps(gem.dialog().json()).count('"allowConfig": true') == (2 if cbp.dropdown_config else 1)

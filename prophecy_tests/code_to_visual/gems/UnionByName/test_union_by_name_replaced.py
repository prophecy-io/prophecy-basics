"""UnionByName is replaced by prophecy_basics.Union, whose migrateFrom maps it: the same rows and columns as
UnionByName (by name, all columns, duplicates kept)."""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")

HERE = os.path.dirname(os.path.abspath(__file__))
GEMS = os.path.join(HERE, "..", "..", "..", "..", "gems")
OLD = "prophecy_basics.UnionByName"


def load(name):
    spec = importlib.util.spec_from_file_location(f"{name.lower()}_under_test", os.path.join(GEMS, f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def gem():
    return load("UnionByName").UnionByName()


@pytest.fixture(scope="module")
def union_module():
    return load("Union")


@pytest.fixture(scope="module")
def union(union_module):
    return union_module.Union()


@pytest.fixture(scope="module")
def union_fields(union_module):
    import dataclasses
    return {f.name for f in dataclasses.fields(union_module.Union.UnionProperties)}


def test_allow_missing_columns_continues_quietly(union, union_fields):
    result = union.migrateFrom(OLD, {"relation_name": ["a", "b"], "schemas": ["[]", "[]"],
                                     "missingColumnOps": "allowMissingColumns"}, [])
    assert result["gemVersion"] == 1
    props = result["properties"]
    assert props["relation_name"] == ["a", "b"] and props["slugs"] == ["in0", "in1"]
    assert (props["columnMatch"], props["keepColumns"], props["onMismatch"]) == ("name", "all", "ignore")
    assert props["preserveDuplicates"] is True and props["dynamicColumns"] is False
    assert set(props) <= union_fields


def test_name_based_union_stops_the_run(union):
    props = union.migrateFrom(OLD, {"relation_name": ["a", "b"], "missingColumnOps": "'nameBasedUnionOperation'"},
                              [])["properties"]
    assert (props["onMismatch"], props["schemas"], props["slugs"]) == ("error", [], ["in0", "in1"])


def test_an_unknown_setting_refuses(union, union_module):
    with pytest.raises(union_module.MigrationRefused) as refused:
        union.migrateFrom(OLD, {"missingColumnOps": "somethingElse"}, [])
    assert (refused.value.code, refused.value.message, refused.value.settings) == \
        ("unsupportedSetting", "This UnionByName has an unknown setting (somethingElse).", ["missingColumnOps"])


def test_hidden_from_the_palette_with_no_migration_of_its_own(gem):
    assert gem.isHidden is True
    for name in ("fullMigrate", "replaces", "migrateFrom"):
        assert name not in type(gem).__dict__, name

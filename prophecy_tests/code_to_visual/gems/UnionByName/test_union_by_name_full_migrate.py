"""UnionByName is replaced by prophecy_basics.Union through its fullMigrate (the old gem owns the migration through
its gem versions): the same rows and columns as the Union migrateUp produced before (by name, all columns, duplicates kept)."""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")

HERE = os.path.dirname(os.path.abspath(__file__))
GEMS = os.path.join(HERE, "..", "..", "..", "..", "gems")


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
def union_fields():
    import dataclasses
    return {f.name for f in dataclasses.fields(load("Union").Union.UnionProperties)}


def test_allow_missing_columns_continues_quietly(gem, union_fields):
    target = gem.fullMigrate({"relation_name": ["a", "b"], "schemas": ["[]", "[]"],
                              "missingColumnOps": "allowMissingColumns"})
    assert (target["component"], target["projectName"], target["gemVersion"]) == ("Union", "prophecy_basics", 1)
    props = target["properties"]
    assert props["relation_name"] == ["a", "b"] and props["slugs"] == ["in0", "in1"]
    assert (props["columnMatch"], props["keepColumns"], props["onMismatch"]) == ("name", "all", "ignore")
    assert props["preserveDuplicates"] is True and props["dynamicColumns"] is False
    assert set(props) <= union_fields


def test_name_based_union_stops_the_run(gem):
    assert gem.fullMigrate({"relation_name": ["a", "b"], "missingColumnOps": "'nameBasedUnionOperation'"})[
        "properties"]["onMismatch"] == "error"


def test_an_unknown_setting_refuses(gem):
    with pytest.raises(ValueError, match="unknown setting"):
        gem.fullMigrate({"missingColumnOps": "somethingElse"})


def test_hidden_from_the_palette(gem):
    assert gem.isHidden is True

"""A gem dropped on the canvas with no input connected has no schema yet. Its macro call must still be valid Jinja:
an empty positional argument (DataCleansing([],,...)) makes dbt fail on the whole project with
"Compilation Error unexpected ','", before the gem's own "connect the input port" message can help.

Every gem whose default properties render is checked; the gems that refuse to render without an input
(apply raises "input schema is empty") write no call and are skipped."""
import dataclasses
import importlib.util
import inspect
import json
import os
import sys

import pytest

pytest.importorskip("prophecy")
import jinja2  # noqa: E402

GEMS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "gems")
GEM_NAMES = sorted(f[:-3] for f in os.listdir(GEMS_DIR)
                   if f.endswith(".py") and f not in ("__init__.py", "setup.py"))
SCHEMA = json.dumps([{"name": "id", "dataType": "integer"}, {"name": "name", "dataType": "string"}])


def _load(name):
    spec = importlib.util.spec_from_file_location(f"no_input_gem_{name}", os.path.join(GEMS_DIR, f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    cls = getattr(module, name)
    props_cls = next(v for v in vars(cls).values() if inspect.isclass(v) and dataclasses.is_dataclass(v))
    return cls(), props_cls


def _default_call(name):
    gem, props_cls = _load(name)
    try:
        return gem, props_cls, gem.apply(props_cls())
    except (ValueError, AttributeError) as e:
        pytest.skip(f"{name} writes no call without an input: {e}")


@pytest.mark.parametrize("name", GEM_NAMES)
def test_no_input_call_is_valid_jinja(name):
    _, _, code = _default_call(name)
    jinja2.Environment().parse(code)
    assert ",," not in code.replace(" ", ""), code


@pytest.mark.parametrize("name,expected", [
    ("DataCleansing", "DataCleansing([],[],'keepOriginal',"),
    ("DynamicSelect", "DynamicSelect([],[],[],'SELECT_FIELD_TYPES',"),
    ("Imputation", "Imputation([],[],[],'null_val',"),
])
def test_no_input_schema_is_an_empty_list(name, expected):
    _, _, code = _default_call(name)
    assert expected in code, code


@pytest.mark.parametrize("name", ["DataCleansing", "DynamicSelect", "Imputation"])
def test_connected_schema_is_written_as_before(name):
    gem, props_cls, _ = _default_call(name)
    code = gem.apply(dataclasses.replace(props_cls(), relation_name=["in0"], schema=SCHEMA))
    assert f"(['in0'],{SCHEMA}," in code, code


@pytest.mark.parametrize("name", ["DataCleansing", "DynamicSelect", "Imputation"])
def test_no_input_call_reopens(name, reopen):
    gem, props_cls, code = _default_call(name)
    _, props = reopen(code)
    assert gem.apply(props).replace(" ", "") == code.replace(" ", "")

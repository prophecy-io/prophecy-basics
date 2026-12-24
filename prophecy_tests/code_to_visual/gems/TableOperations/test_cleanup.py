"""TableOperations: validation diagnostics point at the property path the form binds to."""
from table_operations_helpers import errors, gem_of, props


def test_blank_run_ddl_is_reported_on_the_property_path(project):
    gem = gem_of(project)
    assert errors(gem, props(gem, action="runDDL", runDDL="")) == ["properties.runDDL"]

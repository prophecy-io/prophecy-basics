"""FuzzyMatch validate: plain messages, empty match columns, and which checks apply to which mode."""
import json
from types import SimpleNamespace

SCHEMA = json.dumps({"fields": [{"name": "id"}, {"name": "name"}]})
CONTEXT = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")


def errors_for(project, schema=SCHEMA, **properties):
    gem = project.gems[("prophecy_basics", "FuzzyMatch")].instance
    matches = [gem.AddMatchField(columnName=c, matchFunction="name") for c in properties.pop("columns", ["name"])]
    props = gem.FuzzyMatchProperties(matchFields=matches, **properties)
    component = SimpleNamespace(properties=props, ports=SimpleNamespace(inputs=[SimpleNamespace(schema=schema)]))
    return {(d.path, d.message) for d in gem.validate(CONTEXT, component) if d.severity.name == "Error" and d.path.startswith("component.")}


def test_a_valid_purge_config_has_no_errors(project):
    assert errors_for(project, mode="PURGE", recordIdCol="id") == set()


def test_a_match_field_without_a_column_is_an_error_naming_the_row(project):
    errors = errors_for(project, mode="PURGE", recordIdCol="id", columns=["name", ""])
    assert ("component.properties.matchFields", "Match field 2 has no column selected.") in errors


def test_an_empty_match_column_is_reported_before_the_input_schema_is_known(project):
    errors = errors_for(project, schema=None, mode="MERGE", sourceIdCol="s", recordIdCol="id", columns=[""])
    assert ("component.properties.matchFields", "Match field 1 has no column selected.") in errors


def test_purge_ignores_a_stale_source_id_that_is_not_in_the_input(project):
    errors = errors_for(project, mode="PURGE", recordIdCol="id", sourceIdCol="gone")
    assert not [path for path, _ in errors if path.endswith("sourceIdCol")]


def test_merge_reports_a_source_id_that_is_not_in_the_input(project):
    errors = errors_for(project, mode="MERGE", sourceIdCol="gone", recordIdCol="id")
    assert ("component.properties.sourceIdCol", "Source ID column 'gone' is not in the input.") in errors


def test_a_missing_record_id_column_is_explained_in_plain_words(project):
    errors = errors_for(project, mode="PURGE", recordIdCol="gone")
    assert ("component.properties.recordIdCol", "Record ID column 'gone' is not in the input.") in errors

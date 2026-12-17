"""XMLParse: the schema box placeholder describes the children of the root element, not the root itself."""
import json

CODE = "{{ prophecy_basics.XMLParse(['t'], 'xml_col', 'parseFromSchema', '', 'STRUCT<a: INT>') }}"


def test_dialog_builds_with_a_schema_placeholder_without_the_root_level(reopen):
    gem, _ = reopen(CODE)
    dialog = json.dumps(gem.dialog().json())
    assert "person: STRUCT<" in dialog
    assert "root:" not in dialog

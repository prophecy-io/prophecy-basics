-- Test: RecordID string ids are padded to the requested size but never truncated (Snowflake)
-- Row order from "order by 1" is arbitrary, so ids are compared as sorted lists.

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE test_record_id_padding_src AS
SELECT 'a' AS name
UNION ALL SELECT 'b' AS name
UNION ALL SELECT 'c' AS name
{% endset %}
{% do run_query(create_src) %}

{% set cases = [
    {"name": "start 999999, size 6: ids grow to 7 digits", "size": 6, "start": 999999, "limit": 2, "expect": ["1000000", "999999"]},
    {"name": "start 998, size 3: ids grow to 4 digits", "size": 3, "start": 998, "limit": 3, "expect": ["1000", "998", "999"]},
    {"name": "size 0: ids are not padded or blanked", "size": 0, "start": 1000, "limit": 2, "expect": ["1000", "1001"]},
    {"name": "start 1000, size 6: ids are still zero-padded", "size": 6, "start": 1000, "limit": 2, "expect": ["001000", "001001"]}
] %}

{% for case in cases %}
    {% set macro_query %}
    WITH src AS (
        SELECT * FROM test_record_id_padding_src ORDER BY name LIMIT {{ case.limit }}
    ),
    ids AS (
        {{ prophecy_basics.RecordID(['src'], 'incremental_id', 'rid', 'string', case.size, case.start, 'tableLevel', 'last_column', [], []) }}
    )
    SELECT * FROM ids
    {% endset %}
    {% set results = run_query(macro_query) %}
    {% set actual = results.columns["RID"].values() | map('string') | sort | list %}
    {% if actual != case.expect %}
        {{ exceptions.raise_compiler_error("RecordID padding test '" ~ case.name ~ "' FAILED: expected " ~ case.expect ~ ", got " ~ actual) }}
    {% endif %}
{% endfor %}
{% endif %}

SELECT 1 WHERE 1=0

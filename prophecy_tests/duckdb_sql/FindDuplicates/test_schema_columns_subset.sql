-- Test: FindDuplicates macro - input columns missing from schema_columns still pass through (DuckDB)
-- Source data: (id, name, v); schema_columns lists only id and name; unique by id
-- Expected: output has columns id, name, v

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE test_find_dup_subset_src AS
SELECT 1 AS id, 'Alice' AS name, 10 AS v
UNION ALL SELECT 1 AS id, 'Alice' AS name, 20 AS v
UNION ALL SELECT 2 AS id, 'Bob' AS name, 30 AS v
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.FindDuplicates(
    'test_find_dup_subset_src',
    ['id'],
    'equal_to',
    'unique',
    1, 0, 0,
    'selectedCols',
    ['id', 'name'],
    [{'expression': {'expression': 'v'}, 'sortType': 'asc'}]
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% if results.column_names | list != ['id', 'name', 'v'] %}
    {{ exceptions.raise_compiler_error("FindDuplicates subset test FAILED: expected columns id, name, v, got " ~ results.column_names | list) }}
{% endif %}
{% if results | length != 2 %}
    {{ exceptions.raise_compiler_error("FindDuplicates subset test FAILED: expected 2 rows, got " ~ results | length) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

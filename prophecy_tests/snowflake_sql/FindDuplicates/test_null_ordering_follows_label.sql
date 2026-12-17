-- Test: FindDuplicates sort options place NULLs where their labels say (Snowflake)
-- Uses LocalStack Snowflake emulator for CI/CD
--
-- Source data: one group (id = 1) with v = 3, NULL, 1. The surviving row of the group shows where NULLs sort.
--   asc               ("ascending nulls first")  -> surviving v is NULL
--   asc_nulls_last    ("ascending nulls last")   -> surviving v is 1
--   desc_nulls_first  ("descending nulls first") -> surviving v is NULL
--   desc              ("descending nulls last")  -> surviving v is 3

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE test_find_dup_null_order_src AS
SELECT 1 AS ID, 3 AS V
UNION ALL SELECT 1 AS ID, NULL AS V
UNION ALL SELECT 1 AS ID, 1 AS V
{% endset %}
{% do run_query(create_src) %}

{% set expected_surviving_v = {
    'asc': none,
    'asc_nulls_last': 1,
    'desc_nulls_first': none,
    'desc': 3
} %}

{% for sort_type, expected_v in expected_surviving_v.items() %}
{% set macro_query %}
{{ prophecy_basics.FindDuplicates(
    'test_find_dup_null_order_src',
    ['ID'],
    'equal_to',
    'unique',
    1, 0, 0,
    'selectedCols',
    ['ID', 'V'],
    [{'expression': {'expression': 'V'}, 'sortType': sort_type}]
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% if results | length != 1 %}
    {{ exceptions.raise_compiler_error("FindDuplicates null ordering test FAILED for sortType '" ~ sort_type ~ "': expected 1 row, got " ~ results | length) }}
{% elif results.rows[0][1] != expected_v %}
    {{ exceptions.raise_compiler_error("FindDuplicates null ordering test FAILED for sortType '" ~ sort_type ~ "': surviving V should be " ~ expected_v ~ ", got " ~ results.rows[0][1]) }}
{% endif %}
{% endfor %}
{% endif %}

SELECT 1 WHERE 1=0

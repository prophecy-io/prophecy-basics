-- Test: FindDuplicates sort options place NULLs where their labels say (Databricks SQL)
-- Requires a real Databricks cluster
--
-- Source data: one group (id = 1) with v = 3, NULL, 1. The surviving row of the group shows where NULLs sort.
--   asc               ("ascending nulls first")  -> surviving v is NULL
--   asc_nulls_last    ("ascending nulls last")   -> surviving v is 1
--   desc_nulls_first  ("descending nulls first") -> surviving v is NULL
--   desc              ("descending nulls last")  -> surviving v is 3

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_find_dup_null_order_src AS
SELECT 1 AS id, 3 AS v
UNION ALL SELECT 1 AS id, NULL AS v
UNION ALL SELECT 1 AS id, 1 AS v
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
    ['id'],
    'equal_to',
    'unique',
    1, 0, 0,
    'selectedCols',
    ['id', 'v'],
    [{'expression': {'expression': 'v'}, 'sortType': sort_type}]
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% if results | length != 1 %}
    {{ exceptions.raise_compiler_error("FindDuplicates null ordering test FAILED for sortType '" ~ sort_type ~ "': expected 1 row, got " ~ results | length) }}
{% elif results.rows[0][1] != expected_v %}
    {{ exceptions.raise_compiler_error("FindDuplicates null ordering test FAILED for sortType '" ~ sort_type ~ "': surviving v should be " ~ expected_v ~ ", got " ~ results.rows[0][1]) }}
{% endif %}
{% endfor %}
{% endif %}

SELECT 1 WHERE 1=0

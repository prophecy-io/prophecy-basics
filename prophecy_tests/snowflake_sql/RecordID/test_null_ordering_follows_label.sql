-- Test: RecordID sort options place NULLs where their labels say (Snowflake)
-- Uses LocalStack Snowflake emulator for CI/CD
--
-- Source data: v = 3, NULL, 1. The ID given to the NULL row shows where NULLs sort.
--   asc               ("ascending nulls first")  -> NULL row gets ID 1
--   asc_nulls_last    ("ascending nulls last")   -> NULL row gets ID 3
--   desc_nulls_first  ("descending nulls first") -> NULL row gets ID 1
--   desc              ("descending nulls last")  -> NULL row gets ID 3

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE test_record_id_null_order_src AS
SELECT 1 AS id, 3 AS v
UNION ALL SELECT 2 AS id, NULL AS v
UNION ALL SELECT 3 AS id, 1 AS v
{% endset %}
{% do run_query(create_src) %}

{% set expected_null_row_ids = {
    'asc': 1,
    'asc_nulls_last': 3,
    'desc_nulls_first': 1,
    'desc': 3
} %}

{% for sort_type, expected_id in expected_null_row_ids.items() %}
{% set macro_query %}
{{ prophecy_basics.RecordID(
    ['test_record_id_null_order_src'],
    'incremental_id',
    'rid',
    'integer',
    6, 1,
    'groupLevel',
    'last_column',
    [],
    [{'expression': {'expression': 'v'}, 'sortType': sort_type}]
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% for row in results.rows %}
    {% if row[1] is none and row[2] != expected_id %}
        {{ exceptions.raise_compiler_error("RecordID null ordering test FAILED for sortType '" ~ sort_type ~ "': NULL row should get ID " ~ expected_id ~ ", got " ~ row[2]) }}
    {% endif %}
{% endfor %}
{% endfor %}
{% endif %}

SELECT 1 WHERE 1=0

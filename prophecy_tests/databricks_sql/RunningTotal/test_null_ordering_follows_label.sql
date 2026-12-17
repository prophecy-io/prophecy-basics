-- Test: RunningTotal sort options place NULLs where their labels say (Databricks SQL)
-- Requires a real Databricks cluster
-- Rows: (v, amt) = (3, 10), (NULL, 20), (1, 30). The running total on the NULL row shows where NULLs sort.
--   asc               ("ascending nulls first")  -> NULL first -> 20
--   asc_nulls_last    ("ascending nulls last")   -> NULL last  -> 60
--   desc_nulls_first  ("descending nulls first") -> NULL first -> 20
--   desc              ("descending nulls last")  -> NULL last  -> 60

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_running_total_null_order_src AS
SELECT 1 AS id, 3 AS v, 10 AS amt
UNION ALL SELECT 2 AS id, NULL AS v, 20 AS amt
UNION ALL SELECT 3 AS id, 1 AS v, 30 AS amt
{% endset %}
{% do run_query(create_src) %}

{% set expected_null_row_totals = {
    'asc': 20,
    'asc_nulls_last': 60,
    'desc_nulls_first': 20,
    'desc': 60
} %}

{% for sort_type, expected_total in expected_null_row_totals.items() %}
{% set macro_query %}
{{ prophecy_basics.RunningTotal(
    ['test_running_total_null_order_src'],
    [],
    ['amt'],
    'RunTot_',
    [{'expression': {'expression': 'v'}, 'sortType': sort_type}]
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% set null_row_totals = [] %}
{% for row in results.rows if row[1] is none %}
    {% do null_row_totals.append(row[3]) %}
{% endfor %}
{% if null_row_totals != [expected_total] %}
    {{ exceptions.raise_compiler_error("RunningTotal null ordering test FAILED for sortType '" ~ sort_type ~ "': expected one NULL row with total " ~ expected_total ~ ", got " ~ null_row_totals) }}
{% endif %}
{% endfor %}
{% endif %}

SELECT 1 WHERE 1=0

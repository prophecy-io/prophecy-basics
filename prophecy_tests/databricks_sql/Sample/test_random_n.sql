-- Test: Sample macro - randomN keeps at most N rows, overall and per group (Databricks)
-- Requires a real Databricks cluster (uses Databricks-specific SELECT * EXCEPT syntax)
--
-- Source data: 7 rows, group A has 3 rows and group B has 4 rows
--   randomN, N=3, whole dataset        -> 3 rows
--   randomN, N=2, grouped by group     -> 4 rows (2 from A + 2 from B)
--   randomN, N=100, whole dataset      -> 7 rows (N larger than the table)

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_sample_random_n_src AS
SELECT 1 AS id, 'A' AS grp
UNION ALL SELECT 2 AS id, 'A' AS grp
UNION ALL SELECT 3 AS id, 'A' AS grp
UNION ALL SELECT 4 AS id, 'B' AS grp
UNION ALL SELECT 5 AS id, 'B' AS grp
UNION ALL SELECT 6 AS id, 'B' AS grp
UNION ALL SELECT 7 AS id, 'B' AS grp
{% endset %}
{% do run_query(create_src) %}

{% set dataset_query %}
{{ prophecy_basics.Sample(['test_sample_random_n_src'], '[]', 'sampleDataset', [], 1002, 'randomN', 3, []) }}
{% endset %}
{% set dataset_rows = run_query(dataset_query) | length %}
{% if dataset_rows != 3 %}
    {{ exceptions.raise_compiler_error("Sample randomN test FAILED: expected 3 rows for N=3, got " ~ dataset_rows) }}
{% endif %}

{% set group_query %}
select grp, count(*) as kept from (
{{ prophecy_basics.Sample(['test_sample_random_n_src'], '[]', 'sampleGroup', ['grp'], 1002, 'randomN', 2, []) }}
) kept_rows group by grp order by grp
{% endset %}
{% set group_counts = run_query(group_query).rows | map('list') | list %}
{% if group_counts != [['A', 2], ['B', 2]] %}
    {{ exceptions.raise_compiler_error("Sample randomN test FAILED: expected 2 rows from each group for N=2, got " ~ group_counts) }}
{% endif %}

{% set large_n_query %}
{{ prophecy_basics.Sample(['test_sample_random_n_src'], '[]', 'sampleDataset', [], 1002, 'randomN', 100, []) }}
{% endset %}
{% set large_n_rows = run_query(large_n_query) | length %}
{% if large_n_rows != 7 %}
    {{ exceptions.raise_compiler_error("Sample randomN test FAILED: expected all 7 rows for N=100, got " ~ large_n_rows) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

-- Test: FindDuplicates macro - input columns named like the macro's own helper columns (Databricks SQL)
-- Validates that an input column called row_num or group_count is neither used for filtering
-- nor dropped from the output.
--
-- Case A: input (id, row_num) = (1,1), (1,1), (2,5); unique by id
--   Expected: 2 rows, output still has row_num with values {1, 5}
-- Case B: input (id, group_count) = (1,10), (1,20), (2,30); custom_group_count greater_than 1
--   Expected: only the 2 rows with id = 1, output still has group_count

{% if execute %}
{% set create_row_num_src %}
CREATE OR REPLACE TEMPORARY VIEW test_find_dup_helper_row_num_src AS
SELECT 1 AS id, 1 AS row_num
UNION ALL SELECT 1 AS id, 1 AS row_num
UNION ALL SELECT 2 AS id, 5 AS row_num
{% endset %}
{% do run_query(create_row_num_src) %}

{% set unique_query %}
{{ prophecy_basics.FindDuplicates(
    'test_find_dup_helper_row_num_src',
    ['id'],
    'equal_to',
    'unique',
    1, 0, 0,
    'selectedCols',
    ['id', 'row_num'],
    [{'expression': {'expression': 'row_num'}, 'sortType': 'asc'}]
) }}
{% endset %}
{% set unique_results = run_query(unique_query) %}
{% if unique_results.column_names | list != ['id', 'row_num'] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected columns id, row_num, got " ~ unique_results.column_names | list) }}
{% endif %}
{% if unique_results | length != 2 %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected 2 unique rows, got " ~ unique_results | length) }}
{% endif %}
{% set row_num_values = unique_results.columns['row_num'].values() | sort | list %}
{% if row_num_values != [1, 5] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected row_num values [1, 5], got " ~ row_num_values) }}
{% endif %}

{% set create_group_count_src %}
CREATE OR REPLACE TEMPORARY VIEW test_find_dup_helper_group_count_src AS
SELECT 1 AS id, 10 AS group_count
UNION ALL SELECT 1 AS id, 20 AS group_count
UNION ALL SELECT 2 AS id, 30 AS group_count
{% endset %}
{% do run_query(create_group_count_src) %}

{% set group_count_query %}
{{ prophecy_basics.FindDuplicates(
    'test_find_dup_helper_group_count_src',
    ['id'],
    'greater_than',
    'custom_group_count',
    1, 0, 0,
    'selectedCols',
    ['id', 'group_count'],
    []
) }}
{% endset %}
{% set group_count_results = run_query(group_count_query) %}
{% if group_count_results.column_names | list != ['id', 'group_count'] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected columns id, group_count, got " ~ group_count_results.column_names | list) }}
{% endif %}
{% set ids = group_count_results.columns['id'].values() | list %}
{% if ids != [1, 1] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected only the two id=1 rows, got ids " ~ ids) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

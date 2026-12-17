-- Test: FindDuplicates macro - input columns named like the macro's own helper columns (Snowflake)
-- Validates that an input column called row_num or group_count is neither used for filtering
-- nor dropped from the output.
--
-- Case A: input (id, row_num) = (1,1), (1,1), (2,5); unique by id
--   Expected: 2 rows, output still has row_num with values {1, 5}
-- Case B: input (id, group_count) = (1,10), (1,20), (2,30); custom_group_count greater_than 1
--   Expected: only the 2 rows with id = 1, output still has group_count

{% if execute %}
{% set create_row_num_src %}
CREATE OR REPLACE TEMPORARY TABLE test_find_dup_helper_row_num_src AS
SELECT 1 AS ID, 1 AS ROW_NUM
UNION ALL SELECT 1 AS ID, 1 AS ROW_NUM
UNION ALL SELECT 2 AS ID, 5 AS ROW_NUM
{% endset %}
{% do run_query(create_row_num_src) %}

{% set unique_query %}
{{ prophecy_basics.FindDuplicates(
    'test_find_dup_helper_row_num_src',
    ['ID'],
    'equal_to',
    'unique',
    1, 0, 0,
    'selectedCols',
    ['ID', 'ROW_NUM'],
    [{'expression': {'expression': 'ROW_NUM'}, 'sortType': 'asc'}]
) }}
{% endset %}
{% set unique_results = run_query(unique_query) %}
{% if unique_results.column_names | list != ['ID', 'ROW_NUM'] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected columns ID, ROW_NUM, got " ~ unique_results.column_names | list) }}
{% endif %}
{% if unique_results | length != 2 %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected 2 unique rows, got " ~ unique_results | length) }}
{% endif %}
{% set row_num_values = unique_results.columns['ROW_NUM'].values() | sort | list %}
{% if row_num_values != [1, 5] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected row_num values [1, 5], got " ~ row_num_values) }}
{% endif %}

{% set create_group_count_src %}
CREATE OR REPLACE TEMPORARY TABLE test_find_dup_helper_group_count_src AS
SELECT 1 AS ID, 10 AS GROUP_COUNT
UNION ALL SELECT 1 AS ID, 20 AS GROUP_COUNT
UNION ALL SELECT 2 AS ID, 30 AS GROUP_COUNT
{% endset %}
{% do run_query(create_group_count_src) %}

{% set group_count_query %}
{{ prophecy_basics.FindDuplicates(
    'test_find_dup_helper_group_count_src',
    ['ID'],
    'greater_than',
    'custom_group_count',
    1, 0, 0,
    'selectedCols',
    ['ID', 'GROUP_COUNT'],
    []
) }}
{% endset %}
{% set group_count_results = run_query(group_count_query) %}
{% if group_count_results.column_names | list != ['ID', 'GROUP_COUNT'] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected columns ID, GROUP_COUNT, got " ~ group_count_results.column_names | list) }}
{% endif %}
{% set ids = group_count_results.columns['ID'].values() | list %}
{% if ids != [1, 1] %}
    {{ exceptions.raise_compiler_error("FindDuplicates helper column test FAILED: expected only the two id=1 rows, got ids " ~ ids) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

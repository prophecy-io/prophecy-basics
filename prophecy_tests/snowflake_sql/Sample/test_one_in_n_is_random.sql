-- Test: Sample macro - "1 in N chance per row" is a random draw per row (Snowflake)
-- Source: 10000 rows, N = 4. Each row should be kept with probability 1/4,
-- so about 2500 rows are kept and they are not just the multiples of 4.
-- Grouped case: 2500 groups of 4 rows; picking exactly one row per group is a systematic sample.
-- Today the macro keeps exactly rows 4, 8, 12, ... so the second check fails.
-- Uses LocalStack Snowflake emulator for CI/CD

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE test_sample_one_in_n_src AS
SELECT seq4() + 1 AS ID, MOD(seq4() + 1, 2500) AS G FROM TABLE(GENERATOR(ROWCOUNT => 10000))
{% endset %}
{% do run_query(create_src) %}

{% set dataset_query %}
select count(*) as kept, sum(case when ID % 4 <> 0 then 1 else 0 end) as not_multiple_of_4
from (
{{ prophecy_basics.Sample(['test_sample_one_in_n_src'], '[]', 'sampleDataset', [], 1002, 'oneInN', 4, []) }}
) kept_rows
{% endset %}
{% set dataset_row = run_query(dataset_query).rows[0] %}
{% if dataset_row[0] < 2200 or dataset_row[0] > 2800 %}
    {{ exceptions.raise_compiler_error("Sample oneInN dataset test FAILED: expected 2200-2800 rows of 10000 with N=4, got " ~ dataset_row[0]) }}
{% endif %}
{% if dataset_row[1] == 0 %}
    {{ exceptions.raise_compiler_error("Sample oneInN dataset test FAILED: only multiples of 4 were kept, rows are not drawn at random") }}
{% endif %}

{% set group_query %}
select count(*) as kept, count(distinct G) as groups_kept
from (
{{ prophecy_basics.Sample(['test_sample_one_in_n_src'], '[]', 'sampleGroup', ['G'], 1002, 'oneInN', 4, []) }}
) kept_rows
{% endset %}
{% set group_row = run_query(group_query).rows[0] %}
{% if group_row[0] < 2200 or group_row[0] > 2800 %}
    {{ exceptions.raise_compiler_error("Sample oneInN grouped test FAILED: expected 2200-2800 rows of 10000 with N=4, got " ~ group_row[0]) }}
{% endif %}
{% if group_row[0] == group_row[1] %}
    {{ exceptions.raise_compiler_error("Sample oneInN grouped test FAILED: exactly one row was kept per group, rows are not drawn at random") }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

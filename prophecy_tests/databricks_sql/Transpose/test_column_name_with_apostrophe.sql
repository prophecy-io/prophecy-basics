-- Test: Transpose macro keeps apostrophes and backslashes in data column names (Databricks SQL)
-- Source columns it's and a\b; expected Name values exactly it's and a\b

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_transpose_apostrophe_src AS
SELECT 1 AS id, 5 AS `it's`, 7 AS `a\b`
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.Transpose(['test_transpose_apostrophe_src'], ['id'], ["it's", 'a\\b'], 'Name', 'Value', [], true) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% if results | length != 2 %}
    {{ exceptions.raise_compiler_error("Transpose apostrophe test FAILED: expected 2 rows, got " ~ (results | length)) }}
{% endif %}
{% set names = results.rows | map(attribute=1) | list %}
{% if "it's" not in names or 'a\\b' not in names %}
    {{ exceptions.raise_compiler_error("Transpose apostrophe test FAILED: unexpected Name values " ~ names) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

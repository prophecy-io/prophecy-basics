-- Test: Transpose macro with a data column whose name contains a backtick (Databricks SQL)
-- Source column is a`b; expected: one row (id=1, Name = a`b, Value = 5)

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_transpose_backtick_src AS
SELECT 1 AS id, 5 AS `a``b`
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.Transpose(['test_transpose_backtick_src'], ['id'], ['a`b'], 'Name', 'Value', [], false) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% if results | length != 1 %}
    {{ exceptions.raise_compiler_error("Transpose backtick test FAILED: expected 1 row, got " ~ (results | length)) }}
{% endif %}
{% set row = results.rows[0] %}
{% if row[0] | string != '1' or row[1] != 'a`b' or row[2] | string != '5' %}
    {{ exceptions.raise_compiler_error("Transpose backtick test FAILED: unexpected row " ~ row) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

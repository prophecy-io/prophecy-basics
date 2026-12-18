-- Test: Regex macro - tokenize with splitColumns returns whole matches (Databricks SQL)
-- Validates that regexp_extract_all returns the whole match for patterns without
-- a capturing group and for patterns with one
-- Requires a real Databricks cluster
--
-- Source data:
--   'a,b,c' with [^,]+       -> a | b | c
--   'a1b2'  with ([a-z])[0-9] -> a1 | b2

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_regex_tokenize_src AS
SELECT 1 AS id, 'a,b,c' AS text
UNION ALL SELECT 2 AS id, 'a1b2' AS text
{% endset %}
{% do run_query(create_src) %}

{% set no_group_query %}
{{ prophecy_basics.Regex(
    ['test_regex_tokenize_src'],
    [], '', 'text', '[^,]+', 'tokenize',
    false, false, '', false,
    'splitColumns', 3, 'dropExtraWithoutWarning',
    'tok', 'm', false, '_r'
) }}
{% endset %}
{% set no_group_rows = run_query('SELECT tok1, tok2, tok3 FROM (' ~ no_group_query ~ ') WHERE id = 1') %}
{% set no_group_row = no_group_rows.rows[0] %}
{% if no_group_row[0] != 'a' or no_group_row[1] != 'b' or no_group_row[2] != 'c' %}
    {{ exceptions.raise_compiler_error("Regex tokenize test FAILED: pattern without group expected a,b,c, got " ~ no_group_row) }}
{% endif %}

{% set with_group_query %}
{{ prophecy_basics.Regex(
    ['test_regex_tokenize_src'],
    [], '', 'text', '([a-z])[0-9]', 'tokenize',
    false, false, '', false,
    'splitColumns', 2, 'dropExtraWithoutWarning',
    'tok', 'm', false, '_r'
) }}
{% endset %}
{% set with_group_rows = run_query('SELECT tok1, tok2 FROM (' ~ with_group_query ~ ') WHERE id = 2') %}
{% set with_group_row = with_group_rows.rows[0] %}
{% if with_group_row[0] != 'a1' or with_group_row[1] != 'b2' %}
    {{ exceptions.raise_compiler_error("Regex tokenize test FAILED: pattern with group expected a1,b2, got " ~ with_group_row) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

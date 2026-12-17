-- Test: Regex macro - match mode finds the pattern anywhere in the text (Snowflake)
-- Validates that [0-9]+ matches inside 'abc123' (partial match), as on the other warehouses
-- Uses LocalStack Snowflake emulator for CI/CD
--
-- Source data: 1 row with TEXT = 'abc123'
-- Expected: REGEX_MATCH = 1

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY TABLE test_regex_match_src AS
SELECT 'abc123' AS TEXT
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.Regex(
    ['test_regex_match_src'],
    [], '', 'TEXT', '[0-9]+', 'match',
    false, false, '', false,
    'splitColumns', 1, 'dropExtraWithoutWarning',
    'tok', 'REGEX_MATCH', false, '_r'
) }}
{% endset %}
{% set results = run_query('SELECT REGEX_MATCH FROM (' ~ macro_query ~ ')') %}
{% set match_value = results.rows[0][0] %}
{% if match_value != 1 %}
    {{ exceptions.raise_compiler_error("Regex match test FAILED: expected REGEX_MATCH = 1, got " ~ match_value) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

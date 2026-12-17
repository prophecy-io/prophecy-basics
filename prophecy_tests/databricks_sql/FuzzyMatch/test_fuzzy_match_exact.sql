-- Test: FuzzyMatch "exact" match type scores equal values 100 and different values 0 (Databricks SQL)
-- Requires a real Databricks cluster

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_fuzzy_match_exact_src AS
SELECT 1 AS id, 'ABC' AS code
UNION ALL SELECT 2 AS id, 'ABC' AS code
UNION ALL SELECT 3 AS id, 'CBA' AS code
{% endset %}
{% do run_query(create_src) %}

{% set macro_query %}
{{ prophecy_basics.FuzzyMatch(
    ['test_fuzzy_match_exact_src'],
    'PURGE',
    '',
    'id',
    [{'columnName': 'code', 'matchFunction': 'exact'}],
    0,
    true
) }}
{% endset %}
{% set results = run_query(macro_query) %}
{% set actual = [] %}
{% for row in results %}
    {% do actual.append((row[0] | string, row[1] | string, row[2] | float)) %}
{% endfor %}
{% set expected = [('2', '1', 100.0), ('3', '1', 0.0), ('3', '2', 0.0)] %}
{% if actual | sort != expected | sort %}
    {{ exceptions.raise_compiler_error("FuzzyMatch exact test FAILED: expected " ~ expected ~ ", got " ~ (actual | sort)) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

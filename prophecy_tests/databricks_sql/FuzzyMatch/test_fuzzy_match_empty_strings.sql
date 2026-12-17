-- Test: FuzzyMatch scores two empty strings as identical (Databricks SQL)
-- With ANSI mode on, the unguarded Levenshtein score raises DIVIDE_BY_ZERO for two empty strings
-- Rows 1 and 2 have an empty "middle" and the same city, row 3 has an empty "middle" and another city
--   1 vs 2: 100.0, 1 vs 3: 50.0, 2 vs 3: 50.0
-- With a threshold of 60 only the 1 vs 2 pair is returned

{% if execute %}
{% set create_src %}
CREATE OR REPLACE TEMPORARY VIEW test_fuzzy_empty_src AS
SELECT 1 AS id, '' AS middle, 'PARIS' AS city
UNION ALL SELECT 2 AS id, '' AS middle, 'PARIS' AS city
UNION ALL SELECT 3 AS id, '' AS middle, 'TOKYO' AS city
{% endset %}
{% do run_query(create_src) %}

{% set all_pairs_query %}
SELECT record_id1, record_id2, similarity_score FROM (
{{ prophecy_basics.FuzzyMatch(
    'test_fuzzy_empty_src',
    'PURGE',
    '',
    'id',
    [{'columnName': 'middle', 'matchFunction': 'custom'}, {'columnName': 'city', 'matchFunction': 'custom'}],
    0,
    true
) }}
) ORDER BY record_id1, record_id2
{% endset %}
{% set all_pairs = run_query(all_pairs_query) %}
{% set actual_all = [] %}
{% for row in all_pairs.rows %}
    {% do actual_all.append(row[0] ~ '-' ~ row[1] ~ '-' ~ row[2] | float) %}
{% endfor %}
{% set expected_all = ['2-1-100.0', '3-1-50.0', '3-2-50.0'] %}
{% if actual_all != expected_all %}
    {{ exceptions.raise_compiler_error("FuzzyMatch empty strings test FAILED: expected " ~ expected_all ~ ", got " ~ actual_all) }}
{% endif %}

{% set above_threshold_query %}
SELECT record_id1, record_id2, similarity_score FROM (
{{ prophecy_basics.FuzzyMatch(
    'test_fuzzy_empty_src',
    'PURGE',
    '',
    'id',
    [{'columnName': 'middle', 'matchFunction': 'custom'}, {'columnName': 'city', 'matchFunction': 'custom'}],
    60,
    true
) }}
) ORDER BY record_id1, record_id2
{% endset %}
{% set above_threshold = run_query(above_threshold_query) %}
{% set actual_above = [] %}
{% for row in above_threshold.rows %}
    {% do actual_above.append(row[0] ~ '-' ~ row[1] ~ '-' ~ row[2] | float) %}
{% endfor %}
{% if actual_above != ['2-1-100.0'] %}
    {{ exceptions.raise_compiler_error("FuzzyMatch empty strings threshold test FAILED: expected ['2-1-100.0'], got " ~ actual_above) }}
{% endif %}
{% endif %}

SELECT 1 WHERE 1=0

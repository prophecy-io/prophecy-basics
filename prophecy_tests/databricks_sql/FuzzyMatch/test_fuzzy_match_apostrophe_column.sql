-- Test: FuzzyMatch PURGE mode with a match column whose name contains an apostrophe (Databricks SQL)
-- Levenshtein on ANNA / ANNE / BOB: ANNA-ANNE = 75, ANNA-BOB = 0, ANNE-BOB = 0.

WITH test_data AS (
    SELECT 1 AS id, 'ANNA' AS `owner's name`
    UNION ALL
    SELECT 2 AS id, 'ANNE' AS `owner's name`
    UNION ALL
    SELECT 3 AS id, 'BOB' AS `owner's name`
),

actual AS (
    {{ prophecy_basics.FuzzyMatch(
        'test_data',
        'PURGE',
        '',
        'id',
        [{'columnName': "owner's name", 'matchFunction': 'custom'}],
        0,
        true
    ) }}
),

expected AS (
    SELECT '2' AS record_id1, '1' AS record_id2, 75.0 AS similarity_score
    UNION ALL
    SELECT '3', '1', 0.0
    UNION ALL
    SELECT '3', '2', 0.0
)

SELECT 'rows missing from actual' AS problem, * FROM (
    SELECT record_id1, record_id2, CAST(similarity_score AS DOUBLE) AS similarity_score FROM expected
    EXCEPT
    SELECT record_id1, record_id2, CAST(similarity_score AS DOUBLE) FROM actual
)
UNION ALL
SELECT 'unexpected rows in actual' AS problem, * FROM (
    SELECT record_id1, record_id2, CAST(similarity_score AS DOUBLE) FROM actual
    EXCEPT
    SELECT record_id1, record_id2, CAST(similarity_score AS DOUBLE) FROM expected
)

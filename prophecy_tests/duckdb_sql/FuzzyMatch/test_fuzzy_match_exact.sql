-- Test: FuzzyMatch "exact" match type scores equal values 100 and different values 0

WITH src AS (
    SELECT 1 AS id, 'ABC' AS code
    UNION ALL SELECT 2 AS id, 'ABC' AS code
    UNION ALL SELECT 3 AS id, 'CBA' AS code
),

expected AS (
    SELECT '2' AS record_id1, '1' AS record_id2, 100.0 AS similarity_score
    UNION ALL SELECT '3', '1', 0.0
    UNION ALL SELECT '3', '2', 0.0
),

actual AS (
    {{ prophecy_basics.FuzzyMatch(['src'], 'PURGE', '', 'id', [{'columnName': 'code', 'matchFunction': 'exact'}], 0, true) }}
),

missing_from_actual AS (
    SELECT * FROM expected
    EXCEPT
    SELECT record_id1, record_id2, CAST(similarity_score AS DOUBLE) FROM actual
),

unexpected_in_actual AS (
    SELECT record_id1, record_id2, CAST(similarity_score AS DOUBLE) FROM actual
    EXCEPT
    SELECT * FROM expected
)

SELECT 'missing_from_actual' AS problem, * FROM missing_from_actual
UNION ALL
SELECT 'unexpected_in_actual' AS problem, * FROM unexpected_in_actual

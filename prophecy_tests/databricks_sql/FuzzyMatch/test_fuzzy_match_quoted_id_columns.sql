-- Test: FuzzyMatch MERGE mode with id columns whose names need quoting (Databricks SQL)
-- A name with a space (`source system`) and a reserved word (`order`) must work as id columns.
-- Rows 1 and 3 (system A) and 2 (system B) have the same name. Only pairs from different systems are compared,
-- so 1-2 and 3-2 match at 100 and 1-3 is not returned.

WITH test_data AS (
    SELECT 1 AS `order`, 'A' AS `source system`, 'ANNA' AS name
    UNION ALL
    SELECT 2 AS `order`, 'B' AS `source system`, 'ANNA' AS name
    UNION ALL
    SELECT 3 AS `order`, 'A' AS `source system`, 'ANNA' AS name
),

actual AS (
    {{ prophecy_basics.FuzzyMatch(
        'test_data',
        'MERGE',
        'source system',
        'order',
        [{'columnName': 'name', 'matchFunction': 'custom'}],
        0,
        true
    ) }}
),

expected AS (
    SELECT '2' AS record_id1, '1' AS record_id2, 100.0 AS similarity_score
    UNION ALL
    SELECT '3', '2', 100.0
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

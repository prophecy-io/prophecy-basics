-- Test: Transpose macro basic behavior
-- 2 rows x 2 data columns = 4 output rows; NULL values stay NULL; Name holds the column name

WITH test_data AS (
    SELECT 1 AS id, 10 AS q1, 20 AS q2
    UNION ALL
    SELECT 2 AS id, 30 AS q1, NULL AS q2
),

actual_result AS (
    {{ prophecy_basics.Transpose(['test_data'], ['id'], ['q1', 'q2'], 'Name', 'Value', [], false) }}
),

expected_result AS (
    SELECT 1 AS id, 'q1' AS "Name", '10' AS "Value"
    UNION ALL
    SELECT 1 AS id, 'q2' AS "Name", '20' AS "Value"
    UNION ALL
    SELECT 2 AS id, 'q1' AS "Name", '30' AS "Value"
    UNION ALL
    SELECT 2 AS id, 'q2' AS "Name", CAST(NULL AS VARCHAR) AS "Value"
),

missing_rows AS (
    SELECT * FROM expected_result
    EXCEPT
    SELECT * FROM actual_result
),

unexpected_rows AS (
    SELECT * FROM actual_result
    EXCEPT
    SELECT * FROM expected_result
)

-- Test passes if the output matches the expected rows (returns 0 rows)
SELECT 'Transpose basic test failed' AS test_name, 'row count' AS problem
WHERE (SELECT COUNT(*) FROM actual_result) != 4
UNION ALL
SELECT 'Transpose basic test failed', 'missing expected row' FROM missing_rows
UNION ALL
SELECT 'Transpose basic test failed', 'unexpected row' FROM unexpected_rows

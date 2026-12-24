-- Test: Transpose macro with a data column whose name contains an apostrophe
-- Expected: exactly one row (id=1, Name = it's, Value = 5)

WITH test_data AS (
    SELECT 1 AS id, 5 AS "it's"
),

actual_result AS (
    {{ prophecy_basics.Transpose(['test_data'], ['id'], ["it's"], 'Name', 'Value', [], false) }}
),

expected_result AS (
    SELECT 1 AS id, 'it''s' AS "Name", '5' AS "Value"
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

-- Test passes if the output is exactly the expected row (returns 0 rows)
SELECT 'Transpose apostrophe column name test failed' AS test_name, 'row count' AS problem
WHERE (SELECT COUNT(*) FROM actual_result) != 1
UNION ALL
SELECT 'Transpose apostrophe column name test failed', 'missing expected row' FROM missing_rows
UNION ALL
SELECT 'Transpose apostrophe column name test failed', 'unexpected row' FROM unexpected_rows

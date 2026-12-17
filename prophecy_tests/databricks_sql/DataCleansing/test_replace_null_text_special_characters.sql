-- Test: DataCleansing macro with Replace null values in column (Databricks SQL) using text with special characters
-- The replacement text contains an apostrophe and a backslash. Both must reach the result
-- exactly as typed, so the generated string literal has to escape them.
-- Spark string literals treat backslash as an escape, so the expected value is written escaped.

WITH test_data AS (
    SELECT 1 AS id, 'Alice' AS name
    UNION ALL
    SELECT 2 AS id, NULL AS name
),

expected_result AS (
    SELECT 1 AS id, 'Alice' AS name
    UNION ALL
    SELECT 2 AS id, 'it\'s C:\\tmp' AS name
),

actual_result AS (
    {{ prophecy_basics.DataCleansing(
        relation_name=['test_data'],
        schema=[{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}],
        modifyCase='keepOriginal',
        columnNames=['name'],
        replaceNullTextFields=true,
        replaceNullTextWith='it\'s C:\\tmp'
    ) }}
)

-- Test passes if every row matches (returns 0 rows)
-- Test fails if any value differs or a row is missing (returns rows)
SELECT
    'DataCleansing replace nulls special characters test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id
FROM expected_result expected
FULL OUTER JOIN actual_result actual ON expected.id = actual.id
WHERE expected.name IS DISTINCT FROM actual.name
   OR expected.id IS NULL
   OR actual.id IS NULL

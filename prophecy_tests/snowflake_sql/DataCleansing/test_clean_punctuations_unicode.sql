-- Test: DataCleansing macro with Remove unwanted characters -> Punctuations (Snowflake)
-- This test validates that accented and non-English letters survive punctuation removal,
-- and that symbols such as $ + < _ are removed along with punctuation.
-- Snowflake stores unquoted names in upper case and the macro quotes identifiers,
-- so schema and columnNames use upper-case names.

WITH test_data AS (
    -- Create sample test data with accented letters and symbols
    SELECT 1 AS id, 'café-crème, Ünïcode!' AS label
    UNION ALL
    SELECT 2 AS id, 'Price: $5+tax_now <ok>' AS label
    UNION ALL
    SELECT 3 AS id, NULL AS label  -- NULL value
),

expected_result AS (
    -- Expected: punctuation and symbols removed, letters of every language kept
    SELECT 1 AS id, 'cafécrème Ünïcode' AS label
    UNION ALL
    SELECT 2 AS id, 'Price 5taxnow ok' AS label
    UNION ALL
    SELECT 3 AS id, NULL AS label
),

actual_result AS (
    -- Call the DataCleansing macro to remove punctuation from label
    {{ prophecy_basics.DataCleansing(
        relation_name=['test_data'],
        schema=[{"name": "ID", "dataType": "Number"}, {"name": "LABEL", "dataType": "String"}],
        modifyCase='keepOriginal',
        columnNames=['LABEL'],
        cleanPunctuations=true
    ) }}
)

-- Test passes if every row matches (returns 0 rows)
-- Test fails if any value differs or a row is missing (returns rows)
SELECT
    'DataCleansing remove punctuations unicode test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id,
    expected.label AS expected_label,
    actual.label AS actual_label
FROM expected_result expected
FULL OUTER JOIN actual_result actual ON expected.id = actual.id
WHERE expected.label IS DISTINCT FROM actual.label
   OR expected.id IS NULL
   OR actual.id IS NULL

-- Test: DataCleansing macro with "Leading and trailing whitespace" and
-- "Tabs, line breaks and duplicate whitespace" both on (Snowflake)
-- Whitespace runs are collapsed first, so the single spaces left at the ends are then trimmed.
-- NULL stays NULL.
-- Snowflake stores unquoted names in upper case and the macro quotes identifiers,
-- so schema and columnNames use upper-case names.

WITH test_data AS (
    SELECT 1 AS id, CHR(9) || ' a   b' || CHR(10) || ' ' AS duration  -- tab, spaces and line break at both ends
    UNION ALL
    SELECT 2 AS id, '  x  ' AS duration
    UNION ALL
    SELECT 3 AS id, NULL AS duration
),

expected_result AS (
    SELECT 1 AS id, 'a b' AS duration
    UNION ALL
    SELECT 2 AS id, 'x' AS duration
    UNION ALL
    SELECT 3 AS id, NULL AS duration
),

actual_result AS (
    {{ prophecy_basics.DataCleansing(
        relation_name=['test_data'],
        schema=[{"name": "ID", "dataType": "Number"}, {"name": "DURATION", "dataType": "String"}],
        modifyCase='keepOriginal',
        columnNames=['DURATION'],
        trimWhiteSpace=true,
        removeTabsLineBreaksAndDuplicateWhitespace=true
    ) }}
)

-- Test passes if every row matches (returns 0 rows)
-- Test fails if any value differs or a row is missing (returns rows)
SELECT
    'DataCleansing trim with collapse test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id,
    expected.duration AS expected_duration,
    actual.duration AS actual_duration
FROM expected_result expected
FULL OUTER JOIN actual_result actual ON expected.id = actual.id
WHERE expected.duration IS DISTINCT FROM actual.duration
   OR expected.id IS NULL
   OR actual.id IS NULL

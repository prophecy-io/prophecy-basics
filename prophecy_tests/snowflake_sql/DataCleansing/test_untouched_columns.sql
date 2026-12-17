-- Test: DataCleansing macro leaves selected columns untouched when no rule applies to them (Snowflake)
-- Both the string column and the array column are selected, but only trimming is on.
-- The string column is trimmed. The array column is not changed by any rule, so it
-- must come through as it is, without a cast to its type.
-- Snowflake stores unquoted names in upper case and the macro quotes identifiers,
-- so schema and columnNames use upper-case names.

WITH test_data AS (
    SELECT 1 AS id, '  a  ' AS name, ARRAY_CONSTRUCT(1, 2) AS tags
    UNION ALL
    SELECT 2 AS id, NULL AS name, ARRAY_CONSTRUCT(3) AS tags
),

expected_result AS (
    SELECT 1 AS id, 'a' AS name, ARRAY_CONSTRUCT(1, 2) AS tags
    UNION ALL
    SELECT 2 AS id, NULL AS name, ARRAY_CONSTRUCT(3) AS tags
),

actual_result AS (
    {{ prophecy_basics.DataCleansing(
        relation_name=['test_data'],
        schema=[{"name": "ID", "dataType": "Number"}, {"name": "NAME", "dataType": "String"}, {"name": "TAGS", "dataType": "Array"}],
        modifyCase='keepOriginal',
        columnNames=['NAME', 'TAGS'],
        trimWhiteSpace=true
    ) }}
)

SELECT
    'DataCleansing untouched columns test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id,
    expected.name AS expected_name,
    actual.name AS actual_name,
    expected.tags AS expected_tags,
    actual.tags AS actual_tags
FROM expected_result expected
FULL OUTER JOIN actual_result actual ON expected.id = actual.id
WHERE expected.name IS DISTINCT FROM actual.name
   OR expected.tags IS DISTINCT FROM actual.tags
   OR expected.id IS NULL
   OR actual.id IS NULL

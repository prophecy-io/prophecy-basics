-- Test: JSONParse macro with a column name that contains a double quote (Snowflake)
-- The macro quotes the column and the <column>_parsed output name, doubling the embedded quote.
-- Snowflake stores unquoted names in upper case and the macro quotes identifiers, so the column name is upper case.

WITH test_data AS (
    SELECT 1 AS id, '{"a": 5}' AS "ODD""NAME"
),

actual_result AS (
    {{ prophecy_basics.JSONParse(
        relation_name=['test_data'],
        columnName='ODD"NAME',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema=''
    ) }}
)

-- Test passes if the value is parsed (returns 0 rows)
-- Test fails if the macro call does not run or the parsed value differs (returns rows)
SELECT
    'JSONParse double quote column test failed' AS test_name,
    id,
    "ODD""NAME_parsed":a::INT AS actual_value
FROM actual_result
WHERE "ODD""NAME_parsed":a::INT IS DISTINCT FROM 5

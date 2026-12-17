-- Test: XMLParse macro with a column name that contains a double quote (Snowflake)
-- The macro quotes the column and the <column>_parsed output name, doubling the embedded quote.
-- Snowflake stores unquoted names in upper case and the macro quotes identifiers, so the column name is upper case.

WITH test_data AS (
    SELECT 1 AS id, '<r><a>5</a></r>' AS "ODD""NAME"
),

actual_result AS (
    {{ prophecy_basics.XMLParse(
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
    'XMLParse double quote column test failed' AS test_name,
    id,
    XMLGET("ODD""NAME_parsed", 'a'):"$"::INT AS actual_value
FROM actual_result
WHERE XMLGET("ODD""NAME_parsed", 'a'):"$"::INT IS DISTINCT FROM 5

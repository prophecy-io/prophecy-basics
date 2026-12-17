-- Test: XMLParse macro with an ordinary column name and one that contains a double quote (Snowflake)
-- The macro quotes the column and the <column>_parsed output name, doubling an embedded quote.
-- Snowflake stores unquoted names in upper case and the macro quotes identifiers, so the column names are upper case.

WITH test_data AS (
    SELECT 1 AS id, '<r><a>5</a></r>' AS "ODD""NAME", '<r><a>6</a></r>' AS XML_COL
),

double_quote_column AS (
    {{ prophecy_basics.XMLParse(
        relation_name=['test_data'],
        columnName='ODD"NAME',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema=''
    ) }}
),

ordinary_column AS (
    {{ prophecy_basics.XMLParse(
        relation_name=['test_data'],
        columnName='XML_COL',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema=''
    ) }}
)

-- Test passes if every value is parsed (returns 0 rows)
-- Test fails if a macro call does not run or a parsed value differs (returns rows)
SELECT
    'XMLParse double quote column test failed' AS test_name,
    XMLGET("ODD""NAME_parsed", 'a'):"$"::INT AS actual_value
FROM double_quote_column
WHERE XMLGET("ODD""NAME_parsed", 'a'):"$"::INT IS DISTINCT FROM 5

UNION ALL

SELECT
    'XMLParse ordinary column test failed' AS test_name,
    XMLGET("XML_COL_parsed", 'a'):"$"::INT AS actual_value
FROM ordinary_column
WHERE XMLGET("XML_COL_parsed", 'a'):"$"::INT IS DISTINCT FROM 6

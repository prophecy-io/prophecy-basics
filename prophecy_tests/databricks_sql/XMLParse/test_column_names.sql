-- Test: XMLParse macro with column names that need quoting (Databricks SQL)
-- parseFromSchema on a column whose name contains a backtick and on one that contains a space:
--   the parsed column is named <column>_parsed and holds the struct.

WITH test_data AS (
    SELECT 1 AS id, '<r><a>5</a></r>' AS `odd``name`, '<r><a>6</a></r>' AS `my col`
),

backtick_column AS (
    {{ prophecy_basics.XMLParse(
        relation_name=['test_data'],
        columnName='odd`name',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema='a INT'
    ) }}
),

spaced_column AS (
    {{ prophecy_basics.XMLParse(
        relation_name=['test_data'],
        columnName='my col',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema='a INT'
    ) }}
)

-- Test passes if every check matches (returns 0 rows)
-- Test fails if a macro call does not compile or run, or a value differs (returns rows)
SELECT 'XMLParse backtick column test failed' AS test_name,
       CAST(`odd``name_parsed`.a AS STRING) AS actual_value
FROM backtick_column
WHERE `odd``name_parsed`.a IS DISTINCT FROM 5

UNION ALL

SELECT 'XMLParse spaced column test failed' AS test_name,
       CAST(`my col_parsed`.a AS STRING) AS actual_value
FROM spaced_column
WHERE `my col_parsed`.a IS DISTINCT FROM 6

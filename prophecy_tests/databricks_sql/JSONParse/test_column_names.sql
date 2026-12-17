-- Test: JSONParse macro with column names that need quoting (Databricks SQL)
-- Horizontal parsing (parseFromSchema) on a column whose name contains a backtick and on one that contains a space:
--   the parsed column is named <column>_parsed and holds the struct.
-- Vertical flattening (output_single_string_field) on a JSON column with a space in its name, carrying a
--   column with a space in its name: one row per JSON field, with the carried column repeated.
-- Vertical flattening (output_flatten_array) on a JSON column with a space in its name:
--   one row per array element in <column>_flatten, numbered from 1 in <column>_idx.

WITH test_data AS (
    SELECT 1 AS id, '{"a": 5}' AS `odd``name`, '{"a": 6}' AS `my col`
),

horizontal_backtick AS (
    {{ prophecy_basics.JSONParse(
        relation_name=['test_data'],
        columnName='odd`name',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema='STRUCT<a: INT>'
    ) }}
),

horizontal_space AS (
    {{ prophecy_basics.JSONParse(
        relation_name=['test_data'],
        columnName='my col',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema='STRUCT<a: INT>'
    ) }}
),

vertical_data AS (
    SELECT '{"a": "x", "b": "y"}' AS `my json`, 'Alice' AS `first name`
),

vertical_single_string AS (
    {{ prophecy_basics.JSONParse(
        ['vertical_data'],
        'my json',
        'output_single_string_field',
        '',
        '',
        max_recurse_limit='',
        remaining_cols='first name'
    ) }}
),

array_data AS (
    SELECT '[10, 20]' AS `my json`
),

vertical_flatten_array AS (
    {{ prophecy_basics.JSONParse(
        ['array_data'],
        'my json',
        'output_flatten_array',
        '',
        '',
        max_recurse_limit='',
        remaining_cols=''
    ) }}
)

-- Test passes if every check matches (returns 0 rows)
-- Test fails if a macro call does not compile or run, or a value differs (returns rows)
SELECT 'JSONParse horizontal backtick column test failed' AS test_name,
       CAST(`odd``name_parsed`.a AS STRING) AS actual_value
FROM horizontal_backtick
WHERE `odd``name_parsed`.a IS DISTINCT FROM 5

UNION ALL

SELECT 'JSONParse horizontal spaced column test failed' AS test_name,
       CAST(`my col_parsed`.a AS STRING) AS actual_value
FROM horizontal_space
WHERE `my col_parsed`.a IS DISTINCT FROM 6

UNION ALL

SELECT 'JSONParse vertical single string test failed' AS test_name,
       COALESCE(expected.JSON_Name, actual.JSON_Name) AS actual_value
FROM (
    SELECT 'a' AS JSON_Name, 'x' AS JSON_ValueString, 'Alice' AS `first name`
    UNION ALL
    SELECT 'b', 'y', 'Alice'
) expected
FULL OUTER JOIN vertical_single_string actual ON expected.JSON_Name = actual.JSON_Name
WHERE expected.JSON_ValueString IS DISTINCT FROM actual.JSON_ValueString
   OR expected.`first name` IS DISTINCT FROM actual.`first name`

UNION ALL

SELECT 'JSONParse vertical flatten array test failed' AS test_name,
       CAST(COALESCE(expected.`my json_idx`, actual.`my json_idx`) AS STRING) AS actual_value
FROM (
    SELECT '10' AS `my json_flatten`, 1 AS `my json_idx`
    UNION ALL
    SELECT '20', 2
) expected
FULL OUTER JOIN vertical_flatten_array actual ON expected.`my json_idx` = actual.`my json_idx`
WHERE expected.`my json_flatten` IS DISTINCT FROM actual.`my json_flatten`

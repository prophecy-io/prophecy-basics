-- Test: JSONParse macro with quotes and backslashes in the sample record and the schema (Databricks SQL)
-- The sample record contains an apostrophe and an escaped double quote; the schema contains a quoted COMMENT.
-- Both must reach Spark intact, so the parsed values equal the originals.

WITH test_data AS (
    SELECT 1 AS id, '{"name": "O\'Brien", "q": "a\\"b"}' AS json_col
),

parsed_from_sample AS (
    {{ prophecy_basics.JSONParse(['test_data'], 'json_col', 'parseFromSampleRecord', '{"name": "O\'Brien", "q": "a\\"b"}', '') }}
),

parsed_from_schema AS (
    {{ prophecy_basics.JSONParse(['test_data'], 'json_col', 'parseFromSchema', '', 'STRUCT<name: STRING COMMENT \'person name\', q: STRING>') }}
)

-- Test passes if every parsed value matches (returns 0 rows)
SELECT
    'JSONParse sample record with quotes test failed' AS test_name,
    json_col_parsed.name AS actual_name,
    json_col_parsed.q AS actual_q
FROM parsed_from_sample
WHERE json_col_parsed.name IS DISTINCT FROM 'O\'Brien'
   OR json_col_parsed.q IS DISTINCT FROM 'a"b'

UNION ALL

SELECT
    'JSONParse schema with quoted comment test failed' AS test_name,
    json_col_parsed.name AS actual_name,
    json_col_parsed.q AS actual_q
FROM parsed_from_schema
WHERE json_col_parsed.name IS DISTINCT FROM 'O\'Brien'
   OR json_col_parsed.q IS DISTINCT FROM 'a"b'

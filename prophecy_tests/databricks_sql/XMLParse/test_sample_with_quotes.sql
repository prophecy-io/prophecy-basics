-- Test: XMLParse macro with quotes in the sample record and the schema (Databricks SQL)
-- The sample record has an apostrophe in text and a single-quoted attribute; the schema has a quoted COMMENT.
-- Both must reach Spark intact, so the parsed values equal the originals (attribute x becomes field _x).

WITH test_data AS (
    SELECT 1 AS id, '<a x=\'1\'><name>O\'Brien</name></a>' AS xml_col
),

parsed_from_sample AS (
    {{ prophecy_basics.XMLParse(['test_data'], 'xml_col', 'parseFromSampleRecord', '<a x=\'1\'><name>O\'Brien</name></a>', '') }}
),

parsed_from_schema AS (
    {{ prophecy_basics.XMLParse(['test_data'], 'xml_col', 'parseFromSchema', '', 'STRUCT<_x: STRING COMMENT \'attribute x\', name: STRING>') }}
)

-- Test passes if every parsed value matches (returns 0 rows)
SELECT
    'XMLParse sample record with quotes test failed' AS test_name,
    xml_col_parsed._x AS actual_x,
    xml_col_parsed.name AS actual_name
FROM parsed_from_sample
WHERE xml_col_parsed._x IS DISTINCT FROM '1'
   OR xml_col_parsed.name IS DISTINCT FROM 'O\'Brien'

UNION ALL

SELECT
    'XMLParse schema with quoted comment test failed' AS test_name,
    xml_col_parsed._x AS actual_x,
    xml_col_parsed.name AS actual_name
FROM parsed_from_schema
WHERE xml_col_parsed._x IS DISTINCT FROM '1'
   OR xml_col_parsed.name IS DISTINCT FROM 'O\'Brien'

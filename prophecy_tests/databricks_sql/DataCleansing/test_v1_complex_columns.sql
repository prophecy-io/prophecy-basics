-- Test: DataCleansing named form with an ARRAY and a STRUCT column picked, "New input columns" off and the new gem's
-- default options (text NULL to blank and trimmed, numbers NULL to 0, dates and times left as they are). No option
-- applies to ARRAY or STRUCT, so they pass through as they are; they were cast to `array` / `struct`, which Databricks
-- rejects (INCOMPLETE_TYPE_DEFINITION). The gem's schema names them Array and Struct.
{%- set schema = [{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"},
                  {"name": "tags", "dataType": "Array"}, {"name": "info", "dataType": "Struct"}] %}

WITH in0 AS (
    SELECT 1 AS id, ' a ' AS name, array('x', 'y') AS tags, named_struct('k', 1, 'v', 'one') AS info
    UNION ALL SELECT CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS ARRAY<STRING>),
                     CAST(NULL AS STRUCT<k: INT, v: STRING>)
),

r AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=['id', 'name', 'tags', 'info'], trimWhiteSpace=true, escapeTextValue=true, textEmptyMode='nullToBlank', numberEmptyMode='nullToZero', dateEmptyMode='leave', timeEmptyMode='leave') }}
),

actual AS (
    SELECT id, name, to_json(tags) AS tags, to_json(info) AS info, typeof(tags) AS tags_type, typeof(info) AS info_type
    FROM r
),

expected AS (
    SELECT 1 AS id, 'a' AS name, '["x","y"]' AS tags, '{"k":1,"v":"one"}' AS info
    UNION ALL SELECT 0, '', CAST(NULL AS STRING), CAST(NULL AS STRING)
)

SELECT 'DataCleansing ARRAY / STRUCT columns failed' AS test_name, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.id = x.id
WHERE e.name IS DISTINCT FROM x.name OR e.tags IS DISTINCT FROM x.tags OR e.info IS DISTINCT FROM x.info
   OR x.tags_type IS DISTINCT FROM 'array<string>' OR x.info_type IS DISTINCT FROM 'struct<k:int,v:string>'
   OR e.id IS NULL OR x.id IS NULL

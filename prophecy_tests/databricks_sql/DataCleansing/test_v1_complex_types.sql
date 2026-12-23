-- Test: DataCleansing with ARRAY and STRUCT columns picked (Databricks). The gem's schema names them by their bare
-- type ("array", "struct"); no option fits them, so they pass through as they are while the text column is cleaned.
-- Before the fix the macro wrapped every picked column in CAST(... AS array), which does not compile
-- (INCOMPLETE_TYPE_DEFINITION.ARRAY). Covers the original positional form and the named form (gem version 1).
{%- set schema = [{"name": "id", "dataType": "integer"}, {"name": "a", "dataType": "string"}, {"name": "tags", "dataType": "array"}, {"name": "addr", "dataType": "struct"}] %}

WITH in0 AS (
    SELECT 1 AS id, ' x ' AS a, array('p', 'q') AS tags, named_struct('city', 'Pune', 'zip', 411001) AS addr
    UNION ALL SELECT 2 AS id, CAST(NULL AS STRING) AS a, CAST(NULL AS ARRAY<STRING>) AS tags, CAST(NULL AS STRUCT<city: STRING, zip: INT>) AS addr
),

r_v0 AS (
    {{ prophecy_basics.DataCleansing(['in0'], schema, 'keepOriginal', ['id', 'a', 'tags', 'addr'], true, 'NA', true, 0, true) }}
),
r_v1 AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=['id', 'a', 'tags', 'addr'], trimWhiteSpace=true, textEmptyMode='nullToBlank', numberEmptyMode='nullToZero') }}
),

actual AS (
    SELECT 'v0' AS k, id, a, to_json(tags) AS tags, to_json(addr) AS addr FROM r_v0
    UNION ALL SELECT 'v1' AS k, id, a, to_json(tags), to_json(addr) FROM r_v1
),

expected AS (
    SELECT 'v0' AS k, 1 AS id, 'x' AS a, '["p","q"]' AS tags, '{"city":"Pune","zip":411001}' AS addr
    UNION ALL SELECT 'v0', 2, 'NA', CAST(NULL AS STRING), CAST(NULL AS STRING)
    UNION ALL SELECT 'v1', 1, 'x', '["p","q"]', '{"city":"Pune","zip":411001}'
    UNION ALL SELECT 'v1', 2, '', CAST(NULL AS STRING), CAST(NULL AS STRING)
)

SELECT 'DataCleansing complex types failed' AS test_name, COALESCE(e.k, x.k) AS k, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.a IS DISTINCT FROM x.a OR e.tags IS DISTINCT FROM x.tags OR e.addr IS DISTINCT FROM x.addr
    OR e.id IS NULL OR x.id IS NULL

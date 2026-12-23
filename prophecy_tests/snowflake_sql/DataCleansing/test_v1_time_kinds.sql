-- Test: DataCleansing named form, "NULL to custom" on time columns fills every kind of timestamp (TIMESTAMP_NTZ,
-- TIMESTAMP_LTZ, TIMESTAMP_TZ), each column keeps its own type and a TIMESTAMP_TZ value its offset, and columns no option
-- changed (OBJECT, ARRAY, VARIANT) pass through. Three ways the gem reads its columns:
--   ticket: "Remove columns that are entirely NULL" on, "New input columns" off, every column listed; the types are
--           read from the warehouse when the model runs (input_relations)
--   every:  "New input columns" on (excludedColumns=[]), also read when the model runs
--   static: input not split, only the gem's schema is known (every timestamp variant reads Timestamp there)
-- The input is a view, so the warehouse reports its column types as it would for the gem's split input.
{%- set src = api.Relation.create(database=target.database, schema=target.schema, identifier='DC_TEST_TIME_KINDS_SRC') -%}
{%- if execute -%}
    {%- do run_query("CREATE OR REPLACE VIEW " ~ src ~ " AS
        SELECT 1 AS ID, '2024-01-15'::DATE AS D, '2024-01-15 10:30:00'::TIMESTAMP_NTZ AS NTZ,
               '2024-01-15 10:30:00 +05:30'::TIMESTAMP_TZ::TIMESTAMP_LTZ AS LTZ,
               '2024-01-15 10:30:00 +05:30'::TIMESTAMP_TZ AS TZ, OBJECT_CONSTRUCT('a', 1) AS OBJ,
               ARRAY_CONSTRUCT(1, 2) AS ARR, TO_VARIANT(1) AS V
        UNION ALL SELECT 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL") -%}
{%- endif -%}
{%- set schema = [{"name": "ID", "dataType": "Number"}, {"name": "D", "dataType": "Date"},
                  {"name": "NTZ", "dataType": "Timestamp"}, {"name": "LTZ", "dataType": "Timestamp"},
                  {"name": "TZ", "dataType": "Timestamp"}, {"name": "OBJ", "dataType": "Object"},
                  {"name": "ARR", "dataType": "Array"}, {"name": "V", "dataType": "Variant"}] -%}
{%- set all_columns = ['ID', 'D', 'NTZ', 'LTZ', 'TZ', 'OBJ', 'ARR', 'V'] %}

WITH r_ticket AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', removeColumnNullAllRows=true, input_relations=[src]) }}
),
r_every AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=[], replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', excludedColumns=[], input_relations=[src]) }}
),
r_static AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom') }}
),

{%- set checks = "ID, TO_VARCHAR(D) AS D, TO_VARCHAR(NTZ, 'YYYY-MM-DD HH24:MI:SS') AS NTZ,
    TO_VARCHAR(LTZ, 'YYYY-MM-DD HH24:MI:SS') AS LTZ, TO_VARCHAR(TZ, 'YYYY-MM-DD HH24:MI:SS') AS TZ,
    TO_VARCHAR(TZ, 'TZH:TZM') AS TZ_OFFSET, IS_TIMESTAMP_NTZ(TO_VARIANT(NTZ)) AS NTZ_TYPE_KEPT,
    IS_TIMESTAMP_LTZ(TO_VARIANT(LTZ)) AS LTZ_TYPE_KEPT, IS_TIMESTAMP_TZ(TO_VARIANT(TZ)) AS TZ_TYPE_KEPT,
    TO_VARCHAR(OBJ) AS OBJ, TO_VARCHAR(ARR) AS ARR" %}

actual AS (
    SELECT 'ticket' AS K, {{ checks }} FROM r_ticket
    UNION ALL SELECT 'every', {{ checks }} FROM r_every
    UNION ALL SELECT 'static', {{ checks }} FROM r_static
),

expected AS (
    SELECT ks.K, v.* FROM (
        SELECT 1 AS ID, '2024-01-15' AS D, '2024-01-15 10:30:00' AS NTZ, '2024-01-15 10:30:00' AS TZ,
               '+05:30' AS TZ_OFFSET, '{"a":1}' AS OBJ, '[1,2]' AS ARR
        UNION ALL SELECT 2, '1970-01-01', '1970-01-01 00:00:00', '1970-01-01 00:00:00', NULL, NULL, NULL
    ) v
    CROSS JOIN (SELECT 'ticket' AS K UNION ALL SELECT 'every' UNION ALL SELECT 'static') ks
)

SELECT 'DataCleansing time kinds failed' AS TEST_NAME, COALESCE(e.K, x.K) AS K, COALESCE(e.ID, x.ID) AS ID
FROM expected e
FULL OUTER JOIN actual x ON e.K = x.K AND e.ID = x.ID
WHERE e.D IS DISTINCT FROM x.D OR e.NTZ IS DISTINCT FROM x.NTZ OR e.TZ IS DISTINCT FROM x.TZ
   OR (e.ID = 1 AND e.TZ_OFFSET IS DISTINCT FROM x.TZ_OFFSET)
   OR (x.ID = 2 AND x.LTZ IS DISTINCT FROM '1970-01-01 00:00:00')
   OR x.NTZ_TYPE_KEPT IS DISTINCT FROM TRUE OR x.LTZ_TYPE_KEPT IS DISTINCT FROM TRUE
   OR x.TZ_TYPE_KEPT IS DISTINCT FROM TRUE
   OR e.OBJ IS DISTINCT FROM x.OBJ OR e.ARR IS DISTINCT FROM x.ARR OR e.ID IS NULL OR x.ID IS NULL

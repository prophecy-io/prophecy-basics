-- Test: DataCleansing named form, "NULL to custom" on time columns fills every kind of timestamp (TIMESTAMP and
-- TIMESTAMP_NTZ), each column keeps its own type, and columns no option changed (struct, array, map) pass through.
-- Three ways the gem reads its columns:
--   ticket: "Remove columns that are entirely NULL" on, "New input columns" off, every column listed; the types are
--           read from the warehouse when the model runs (input_relations), where TIMESTAMP_NTZ is `timestamp_ntz`
--   every:  "New input columns" on (excludedColumns=[]), also read when the model runs
--   static: input not split, only the gem's schema is known (every timestamp variant reads Timestamp there)
-- The input is a view, so the warehouse reports its column types as it would for the gem's split input.
{%- set src = api.Relation.create(database=target.database, schema=target.schema, identifier='dc_test_time_kinds_src') -%}
{%- if execute -%}
    {%- do run_query("CREATE OR REPLACE VIEW " ~ src ~ " AS
        SELECT 1 AS id, DATE '2024-01-15' AS d, TIMESTAMP '2024-01-15 10:30:00' AS ts,
               TIMESTAMP_NTZ '2024-01-15 10:30:00' AS ntz, named_struct('a', 1) AS st, array(1, 2) AS arr,
               map('k', 1) AS m, 'x' AS s
        UNION ALL SELECT 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL") -%}
{%- endif -%}
{%- set schema = [{"name": "id", "dataType": "Integer"}, {"name": "d", "dataType": "Date"},
                  {"name": "ts", "dataType": "Timestamp"}, {"name": "ntz", "dataType": "Timestamp"},
                  {"name": "st", "dataType": "Struct"}, {"name": "arr", "dataType": "Array"},
                  {"name": "m", "dataType": "Map"}, {"name": "s", "dataType": "String"}] -%}
{%- set all_columns = ['id', 'd', 'ts', 'ntz', 'st', 'arr', 'm', 's'] %}

WITH r_ticket AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', removeColumnNullAllRows=true, input_relations=[src]) }}
),
r_every AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=[], replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', excludedColumns=[], input_relations=[src]) }}
),
r_static AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom') }}
),

actual AS (
    SELECT 'ticket' AS k, id, CAST(d AS STRING) AS d, CAST(ts AS STRING) AS ts, CAST(ntz AS STRING) AS ntz,
           typeof(ts) AS ts_type, typeof(ntz) AS ntz_type, typeof(st) AS st_type, typeof(arr) AS arr_type,
           typeof(m) AS m_type, CAST(st.a AS STRING) AS st_a FROM r_ticket
    UNION ALL SELECT 'every', id, CAST(d AS STRING), CAST(ts AS STRING), CAST(ntz AS STRING), typeof(ts), typeof(ntz),
           typeof(st), typeof(arr), typeof(m), CAST(st.a AS STRING) FROM r_every
    UNION ALL SELECT 'static', id, CAST(d AS STRING), CAST(ts AS STRING), CAST(ntz AS STRING), typeof(ts), typeof(ntz),
           typeof(st), typeof(arr), typeof(m), CAST(st.a AS STRING) FROM r_static
),

expected AS (
    SELECT k, id, d, ts, ntz, 'timestamp' AS ts_type, 'timestamp_ntz' AS ntz_type, 'struct<a:int>' AS st_type,
           'array<int>' AS arr_type, 'map<string,int>' AS m_type, st_a
    FROM (
        SELECT 1 AS id, '2024-01-15' AS d, '2024-01-15 10:30:00' AS ts, '2024-01-15 10:30:00' AS ntz, '1' AS st_a
        UNION ALL SELECT 2, '1970-01-01', '1970-01-01 00:00:00', '1970-01-01 00:00:00', CAST(NULL AS STRING)
    ) v
    CROSS JOIN (SELECT 'ticket' AS k UNION ALL SELECT 'every' UNION ALL SELECT 'static') ks
)

SELECT 'DataCleansing time kinds failed' AS test_name, COALESCE(e.k, x.k) AS k, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.d IS DISTINCT FROM x.d OR e.ts IS DISTINCT FROM x.ts OR e.ntz IS DISTINCT FROM x.ntz
   OR e.ts_type IS DISTINCT FROM x.ts_type OR e.ntz_type IS DISTINCT FROM x.ntz_type
   OR e.st_type IS DISTINCT FROM x.st_type OR e.arr_type IS DISTINCT FROM x.arr_type OR e.m_type IS DISTINCT FROM x.m_type
   OR e.st_a IS DISTINCT FROM x.st_a OR e.id IS NULL OR x.id IS NULL

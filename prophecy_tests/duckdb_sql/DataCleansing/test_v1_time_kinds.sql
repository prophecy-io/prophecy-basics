-- Test: DataCleansing named form, "NULL to custom" on time columns fills every kind of timestamp (TIMESTAMP,
-- TIMESTAMPTZ, TIMESTAMP_NS / _MS / _S), each column keeps its own type, and columns no option changed (STRUCT, LIST,
-- MAP, and lists such as TIMESTAMP[] and DECIMAL(10,2)[], which are not their element's kind) pass through. Three ways the gem reads its columns:
--   ticket: "Remove columns that are entirely NULL" on, "New input columns" off, every column listed; the types are
--           read from the database when the model runs (input_relations)
--   every:  "New input columns" on (excludedColumns=[]), also read when the model runs
--   static: input not split, only the gem's schema is known (every timestamp variant reads Timestamp there)
-- The input is a view, so the database reports its column types as it would for the gem's split input.
{%- set src = api.Relation.create(database=target.database, schema=target.schema, identifier='dc_test_time_kinds_src') -%}
{%- if execute -%}
    {%- do run_query("CREATE OR REPLACE VIEW " ~ src ~ " AS
        SELECT 1 AS id, DATE '2024-01-15' AS d, TIMESTAMP '2024-01-15 10:30:00' AS ts,
               TIMESTAMPTZ '2024-01-15 10:30:00+00' AS tz, CAST('2024-01-15 10:30:00' AS TIMESTAMP_NS) AS ns,
               CAST('2024-01-15 10:30:00' AS TIMESTAMP_MS) AS ms, CAST('2024-01-15 10:30:00' AS TIMESTAMP_S) AS sec,
               {'a': 1} AS st, [1, 2] AS arr, MAP {'k': 1} AS m,
               [TIMESTAMP '2024-01-15 10:30:00'] AS tss, [CAST(1.5 AS DECIMAL(10,2))] AS decs
        UNION ALL SELECT 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL") -%}
{%- endif -%}
{%- set schema = [{"name": "id", "dataType": "Integer"}, {"name": "d", "dataType": "Date"},
                  {"name": "ts", "dataType": "Timestamp"}, {"name": "tz", "dataType": "TimestampTZ"},
                  {"name": "ns", "dataType": "TimestampNs"}, {"name": "ms", "dataType": "TimestampMs"},
                  {"name": "sec", "dataType": "TimestampS"}, {"name": "st", "dataType": "Struct"},
                  {"name": "arr", "dataType": "List"}, {"name": "m", "dataType": "Map"},
                  {"name": "tss", "dataType": "TIMESTAMP[]"}, {"name": "decs", "dataType": "DECIMAL(10,2)[]"}] -%}
{%- set all_columns = ['id', 'd', 'ts', 'tz', 'ns', 'ms', 'sec', 'st', 'arr', 'm', 'tss', 'decs'] %}

WITH r_ticket AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='nullToZero', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', removeColumnNullAllRows=true, input_relations=[src]) }}
),
r_every AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=[], replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='nullToZero', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', excludedColumns=[], input_relations=[src]) }}
),
r_static AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='nullToZero', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom') }}
),

{%- set checks = "id, CAST(d AS VARCHAR) AS d, strftime(ts, '%Y-%m-%d %H:%M:%S') AS ts,
    strftime(ns, '%Y-%m-%d %H:%M:%S') AS ns, strftime(ms, '%Y-%m-%d %H:%M:%S') AS ms,
    strftime(sec, '%Y-%m-%d %H:%M:%S') AS sec, tz IS NOT NULL AS tz_filled,
    typeof(ts) AS ts_type, typeof(tz) AS tz_type, typeof(ns) AS ns_type, typeof(ms) AS ms_type,
    typeof(sec) AS sec_type, typeof(st) AS st_type, typeof(arr) AS arr_type, typeof(m) AS m_type,
    CAST(st AS VARCHAR) AS st, typeof(tss) AS tss_type, typeof(decs) AS decs_type, tss IS NULL AS tss_null" %}

actual AS (
    SELECT 'ticket' AS k, {{ checks }} FROM r_ticket
    UNION ALL SELECT 'every', {{ checks }} FROM r_every
    UNION ALL SELECT 'static', {{ checks }} FROM r_static
),

expected AS (
    SELECT ks.k, v.* FROM (
        SELECT 1 AS id, '2024-01-15' AS d, '2024-01-15 10:30:00' AS ts, '2024-01-15 10:30:00' AS ns,
               '2024-01-15 10:30:00' AS ms, '2024-01-15 10:30:00' AS sec, '{''a'': 1}' AS st
        UNION ALL SELECT 2, '1970-01-01', '1970-01-01 00:00:00', '1970-01-01 00:00:00', '1970-01-01 00:00:00',
               '1970-01-01 00:00:00', NULL
    ) v
    CROSS JOIN (SELECT 'ticket' AS k UNION ALL SELECT 'every' UNION ALL SELECT 'static') ks
)

SELECT 'DataCleansing time kinds failed' AS test_name, COALESCE(e.k, x.k) AS k, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.d IS DISTINCT FROM x.d OR e.ts IS DISTINCT FROM x.ts OR e.ns IS DISTINCT FROM x.ns OR e.ms IS DISTINCT FROM x.ms
   OR e.sec IS DISTINCT FROM x.sec OR x.tz_filled IS DISTINCT FROM TRUE
   OR x.ts_type IS DISTINCT FROM 'TIMESTAMP' OR x.tz_type IS DISTINCT FROM 'TIMESTAMP WITH TIME ZONE'
   OR x.ns_type IS DISTINCT FROM 'TIMESTAMP_NS' OR x.ms_type IS DISTINCT FROM 'TIMESTAMP_MS'
   OR x.sec_type IS DISTINCT FROM 'TIMESTAMP_S' OR x.st_type IS DISTINCT FROM 'STRUCT(a INTEGER)'
   OR x.arr_type IS DISTINCT FROM 'INTEGER[]' OR x.m_type IS DISTINCT FROM 'MAP(VARCHAR, INTEGER)'
   OR x.tss_type IS DISTINCT FROM 'TIMESTAMP[]' OR x.decs_type IS DISTINCT FROM 'DECIMAL(10,2)[]'
   OR x.tss_null IS DISTINCT FROM (x.id = 2)
   OR e.st IS DISTINCT FROM x.st OR e.id IS NULL OR x.id IS NULL

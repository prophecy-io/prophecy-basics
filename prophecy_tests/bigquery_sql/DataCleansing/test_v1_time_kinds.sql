-- Test: DataCleansing named form, "NULL to custom" on time columns fills TIMESTAMP and DATETIME columns, each keeps its
-- own type, and columns no option changed (STRUCT, ARRAY) pass through. Three ways the gem reads its columns:
--   listed: "Remove columns that are entirely NULL" on, "New input columns" off, every column listed; the types are
--           read from the warehouse when the model runs (input_relations)
--   every:  "New input columns" on (excludedColumns=[]), also read when the model runs
--   static: input not split, only the gem's schema is known
-- The input is a view, so the warehouse reports its column types as it would for the gem's split input.
{%- set src = api.Relation.create(database=target.database, schema=target.schema, identifier='dc_test_time_kinds_src') -%}
{%- if execute -%}
    {%- do run_query("CREATE OR REPLACE VIEW " ~ src ~ " AS
        SELECT 1 AS id, DATE '2024-01-15' AS d, TIMESTAMP '2024-01-15 10:30:00+00' AS ts,
               DATETIME '2024-01-15 10:30:00' AS dt, STRUCT(1 AS a) AS st, [1, 2] AS arr
        UNION ALL SELECT 2, NULL, NULL, NULL, NULL, []") -%}
{%- endif -%}
{%- set schema = [{"name": "id", "dataType": "Integer"}, {"name": "d", "dataType": "Date"},
                  {"name": "ts", "dataType": "Timestamp"}, {"name": "dt", "dataType": "Datetime"},
                  {"name": "st", "dataType": "Struct"}, {"name": "arr", "dataType": "Array"}] -%}
{%- set all_columns = ['id', 'd', 'ts', 'dt', 'st', 'arr'] %}

WITH r_listed AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', removeColumnNullAllRows=true, input_relations=[src]) }}
),
r_every AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=[], replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom', excludedColumns=[], input_relations=[src]) }}
),
r_static AS (
    {{ prophecy_basics.DataCleansing(relation_name=[src], schema=schema, modifyCase='keepOriginal', columnNames=all_columns, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00.0', escapeTextValue=true, textEmptyMode='leave', numberEmptyMode='leave', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom') }}
),

{#- TIMESTAMP_DIFF / DATETIME_DIFF only accept their own type, so they also check each column kept it -#}
{%- set checks = "id, CAST(d AS STRING) AS d, TIMESTAMP_DIFF(ts, TIMESTAMP '1970-01-01 00:00:00+00', SECOND) AS ts_s,
    DATETIME_DIFF(dt, DATETIME '1970-01-01 00:00:00', SECOND) AS dt_s, TO_JSON_STRING(st) AS st,
    TO_JSON_STRING(arr) AS arr" %}

actual AS (
    SELECT 'listed' AS k, {{ checks }} FROM r_listed
    UNION ALL SELECT 'every', {{ checks }} FROM r_every
    UNION ALL SELECT 'static', {{ checks }} FROM r_static
),

expected AS (
    SELECT ks.k, v.* FROM (
        SELECT 1 AS id, '2024-01-15' AS d, 1705314600 AS ts_s, 1705314600 AS dt_s, '{"a":1}' AS st, '[1,2]' AS arr
        UNION ALL SELECT 2, '1970-01-01', 0, 0, 'null', '[]'
    ) v
    CROSS JOIN (SELECT 'listed' AS k UNION ALL SELECT 'every' UNION ALL SELECT 'static') ks
)

SELECT 'DataCleansing time kinds failed' AS test_name, COALESCE(e.k, x.k) AS k, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.d IS DISTINCT FROM x.d OR e.ts_s IS DISTINCT FROM x.ts_s OR e.dt_s IS DISTINCT FROM x.dt_s
   OR e.st IS DISTINCT FROM x.st OR e.arr IS DISTINCT FROM x.arr OR e.id IS NULL OR x.id IS NULL

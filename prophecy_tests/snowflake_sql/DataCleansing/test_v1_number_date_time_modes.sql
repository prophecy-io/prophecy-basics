-- Test: DataCleansing named form (gem version 1), empty-value modes for number, date and time columns.
-- Number: NULL to 0, 0 to NULL, NULL to custom (-1), Leave as is. Date and time: NULL to custom, with a time written
-- without fractional seconds (the redesigned dialog's form) and with them (the form older gems saved).
{%- set t = target.type -%}
{#- Snowflake stores unquoted names in upper case and the macro quotes the schema's names -#}
{%- set ID = "ID" if t == "snowflake" else "id" -%}
{%- set N = "N" if t == "snowflake" else "n" -%}
{%- set D = "D" if t == "snowflake" else "d" -%}
{%- set TS = "TS" if t == "snowflake" else "ts" -%}
{%- set num = "int64" if t == "bigquery" else ("number" if t == "snowflake" else "integer") -%}
{%- set schema = [{"name": ID, "dataType": num}, {"name": N, "dataType": num}, {"name": D, "dataType": "date"}, {"name": TS, "dataType": "timestamp"}] %}

WITH in0 AS (
    SELECT 1 AS id, 5 AS n, DATE '2024-01-15' AS d, TIMESTAMP '2024-01-15 10:30:00' AS ts
    UNION ALL SELECT 2 AS id, CAST(NULL AS INT) AS n, CAST(NULL AS DATE) AS d, CAST(NULL AS TIMESTAMP) AS ts
    UNION ALL SELECT 3 AS id, 0 AS n, DATE '2024-02-01' AS d, TIMESTAMP '2024-02-01 00:00:00' AS ts
),

r_zero AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[N, D, TS], replaceNullNumericWith=-1, escapeTextValue=true, numberEmptyMode='nullToZero', dateEmptyMode='leave', timeEmptyMode='leave') }}
),
r_null AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[N, D, TS], replaceNullForNumericFields=true, replaceNullNumericWith=7, escapeTextValue=true, numberEmptyMode='zeroToNull') }}
),
r_custom AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[N, D, TS], replaceNullNumericWith=-1, replaceNullDateWith='1970-01-01', replaceNullTimeWith='1970-01-01 00:00:00', escapeTextValue=true, numberEmptyMode='nullToCustom', dateEmptyMode='nullToCustom', timeEmptyMode='nullToCustom') }}
),
r_fraction AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[N, D, TS], replaceNullTimeFields=true, replaceNullTimeWith='1999-12-31 23:59:59.0', escapeTextValue=true) }}
),
r_leave AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[N, D, TS], replaceNullForNumericFields=true, replaceNullNumericWith=9, replaceNullDateFields=true, escapeTextValue=true, numberEmptyMode='leave', dateEmptyMode='leave') }}
),

actual AS (
    SELECT 'zero' AS k, id, n, d, ts FROM r_zero
    UNION ALL SELECT 'null' AS k, id, n, d, ts FROM r_null
    UNION ALL SELECT 'custom' AS k, id, n, d, ts FROM r_custom
    UNION ALL SELECT 'fraction' AS k, id, n, d, ts FROM r_fraction
    UNION ALL SELECT 'leave' AS k, id, n, d, ts FROM r_leave
),

expected AS (
    SELECT 'zero' AS k, 1 AS id, 5 AS n, DATE '2024-01-15' AS d, TIMESTAMP '2024-01-15 10:30:00' AS ts
    UNION ALL SELECT 'zero', 2, 0, CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP)
    UNION ALL SELECT 'zero', 3, 0, DATE '2024-02-01', TIMESTAMP '2024-02-01 00:00:00'
    UNION ALL SELECT 'null', 1, 5, DATE '2024-01-15', TIMESTAMP '2024-01-15 10:30:00'
    UNION ALL SELECT 'null', 2, CAST(NULL AS INT), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP)
    UNION ALL SELECT 'null', 3, CAST(NULL AS INT), DATE '2024-02-01', TIMESTAMP '2024-02-01 00:00:00'
    UNION ALL SELECT 'custom', 1, 5, DATE '2024-01-15', TIMESTAMP '2024-01-15 10:30:00'
    UNION ALL SELECT 'custom', 2, -1, DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00'
    UNION ALL SELECT 'custom', 3, 0, DATE '2024-02-01', TIMESTAMP '2024-02-01 00:00:00'
    UNION ALL SELECT 'fraction', 1, 5, DATE '2024-01-15', TIMESTAMP '2024-01-15 10:30:00'
    UNION ALL SELECT 'fraction', 2, CAST(NULL AS INT), CAST(NULL AS DATE), TIMESTAMP '1999-12-31 23:59:59'
    UNION ALL SELECT 'fraction', 3, 0, DATE '2024-02-01', TIMESTAMP '2024-02-01 00:00:00'
    UNION ALL SELECT 'leave', 1, 5, DATE '2024-01-15', TIMESTAMP '2024-01-15 10:30:00'
    UNION ALL SELECT 'leave', 2, CAST(NULL AS INT), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP)
    UNION ALL SELECT 'leave', 3, 0, DATE '2024-02-01', TIMESTAMP '2024-02-01 00:00:00'
)

SELECT 'DataCleansing v1 number/date/time modes failed' AS test_name, COALESCE(e.k, x.k) AS k, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.n IS DISTINCT FROM x.n OR e.d IS DISTINCT FROM x.d OR e.ts IS DISTINCT FROM x.ts
   OR e.id IS NULL OR x.id IS NULL

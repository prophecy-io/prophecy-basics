-- Test: DataCleansing named form (gem version 1), empty-value modes for text columns.
-- Rows: 'x', NULL, '  ' (spaces only) and '' (blank). Spaces at the start and end is on except in the custom and
-- leave cases, so a value of only spaces is blank where it is on. The custom value has an apostrophe, which the named
-- form escapes (escapeTextValue=true).
{%- set t = target.type -%}
{#- Snowflake stores unquoted names in upper case and the macro quotes the schema's names -#}
{%- set ID = "ID" if t == "snowflake" else "id" -%}
{%- set A = "A" if t == "snowflake" else "a" -%}
{%- set schema = [{"name": ID, "dataType": "int64" if t == "bigquery" else ("number" if t == "snowflake" else "integer")}, {"name": A, "dataType": "string"}] %}

WITH in0 AS (
    SELECT 1 AS id, 'x' AS a
    UNION ALL SELECT 2 AS id, CAST(NULL AS STRING) AS a
    UNION ALL SELECT 3 AS id, '  ' AS a
    UNION ALL SELECT 4 AS id, '' AS a
),

r_blank AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], replaceNullTextFields=false, replaceNullTextWith='N/A', trimWhiteSpace=true, escapeTextValue=true, textEmptyMode='nullToBlank') }}
),
r_null AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], replaceNullTextFields=false, replaceNullTextWith='N/A', trimWhiteSpace=true, escapeTextValue=true, textEmptyMode='blankToNull') }}
),
r_custom AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], replaceNullTextFields=false, replaceNullTextWith='O\'Neil', trimWhiteSpace=false, escapeTextValue=true, textEmptyMode='nullToCustom') }}
),
r_leave AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], replaceNullTextFields=true, replaceNullTextWith='NA', trimWhiteSpace=false, escapeTextValue=true, textEmptyMode='leave') }}
),

actual AS (
    SELECT 'blank' AS k, id, a FROM r_blank
    UNION ALL SELECT 'null' AS k, id, a FROM r_null
    UNION ALL SELECT 'custom' AS k, id, a FROM r_custom
    UNION ALL SELECT 'leave' AS k, id, a FROM r_leave
),

expected AS (
    SELECT 'blank' AS k, 1 AS id, 'x' AS a
    UNION ALL SELECT 'blank', 2, ''
    UNION ALL SELECT 'blank', 3, ''
    UNION ALL SELECT 'blank', 4, ''
    UNION ALL SELECT 'null', 1, 'x'
    UNION ALL SELECT 'null', 2, CAST(NULL AS STRING)
    UNION ALL SELECT 'null', 3, CAST(NULL AS STRING)
    UNION ALL SELECT 'null', 4, CAST(NULL AS STRING)
    UNION ALL SELECT 'custom', 1, 'x'
    UNION ALL SELECT 'custom', 2, {{ "'O\\'Neil'" if t in ['databricks', 'bigquery'] else "'O''Neil'" }}
    UNION ALL SELECT 'custom', 3, '  '
    UNION ALL SELECT 'custom', 4, ''
    UNION ALL SELECT 'leave', 1, 'x'
    UNION ALL SELECT 'leave', 2, CAST(NULL AS STRING)
    UNION ALL SELECT 'leave', 3, '  '
    UNION ALL SELECT 'leave', 4, ''
)

SELECT 'DataCleansing v1 text modes failed' AS test_name, COALESCE(e.k, x.k) AS k, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.a IS DISTINCT FROM x.a OR e.id IS NULL OR x.id IS NULL

-- Test: DataCleansing named form, which columns are cleaned (Atoms.ColumnSelector's state, ORB-1470).
-- excludedColumns none: exactly columnNames. excludedColumns a list (even []): every input column except those, and
-- columnNames is ignored (the gem writes columnNames=[] then). Without input_relations the schema argument is used.
{%- set t = target.type -%}
{%- set ID = "ID" if t == "snowflake" else "id" -%}
{%- set A = "A" if t == "snowflake" else "a" -%}
{%- set B = "B" if t == "snowflake" else "b" -%}
{%- set schema = [{"name": ID, "dataType": "int64" if t == "bigquery" else ("number" if t == "snowflake" else "integer")}, {"name": A, "dataType": "string"}, {"name": B, "dataType": "string"}] %}

WITH in0 AS (
    SELECT 1 AS id, ' x ' AS a, ' y ' AS b
),

r_list AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], trimWhiteSpace=true, escapeTextValue=true) }}
),
r_all AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[], trimWhiteSpace=true, escapeTextValue=true, excludedColumns=[]) }}
),
r_but AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[], trimWhiteSpace=true, escapeTextValue=true, excludedColumns=[A]) }}
),
r_none AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=none, trimWhiteSpace=true, escapeTextValue=true, excludedColumns=[B]) }}
),

actual AS (
    SELECT 'list' AS k, id, a, b FROM r_list
    UNION ALL SELECT 'all' AS k, id, a, b FROM r_all
    UNION ALL SELECT 'but' AS k, id, a, b FROM r_but
    UNION ALL SELECT 'none' AS k, id, a, b FROM r_none
),

expected AS (
    SELECT 'list' AS k, 1 AS id, 'x' AS a, ' y ' AS b
    UNION ALL SELECT 'all', 1, 'x', 'y'
    UNION ALL SELECT 'but', 1, ' x ', 'y'
    UNION ALL SELECT 'none', 1, 'x', ' y '
)

SELECT 'DataCleansing column selection failed' AS test_name, COALESCE(e.k, x.k) AS k
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.a IS DISTINCT FROM x.a OR e.b IS DISTINCT FROM x.b OR e.id IS NULL OR x.id IS NULL

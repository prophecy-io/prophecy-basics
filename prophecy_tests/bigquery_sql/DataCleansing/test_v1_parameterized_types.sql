-- Test: DataCleansing named form on BigQuery with parameterized column types in the schema (BIGNUMERIC(38, 18) from a Postgres
-- external source, NUMERIC(38, 9), DECIMAL(38, 18), STRING(10)). BigQuery refuses a parameterized type in a CAST
-- ("Parameterized types are not allowed in CAST expressions"), so the final cast uses the bare type, and a DECIMAL
-- whose scale is over 9 is cast to BIGNUMERIC so it keeps its digits.
{%- set schema = [
    {"name": "id", "dataType": "integer"},
    {"name": "amount", "dataType": "BigNumeric(38, 18)"},
    {"name": "n", "dataType": "Numeric(38, 9)"},
    {"name": "d", "dataType": "decimal(38,18)"},
    {"name": "s", "dataType": "string(10)"}
] %}

WITH in0 AS (
    SELECT 1 AS id, CAST('12345678901234567890.123456789012345678' AS BIGNUMERIC) AS amount,
           CAST('1.5' AS NUMERIC) AS n, CAST('0.123456789012345678' AS BIGNUMERIC) AS d, '  ab ' AS s
    UNION ALL SELECT 2, CAST(NULL AS BIGNUMERIC), CAST(NULL AS NUMERIC), CAST(NULL AS BIGNUMERIC), CAST(NULL AS STRING)
),

actual AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=['id', 'amount', 'n', 'd', 's'], trimWhiteSpace=true, escapeTextValue=true, numberEmptyMode='nullToZero') }}
),

expected AS (
    SELECT 1 AS id, CAST('12345678901234567890.123456789012345678' AS BIGNUMERIC) AS amount,
           CAST('1.5' AS NUMERIC) AS n, CAST('0.123456789012345678' AS BIGNUMERIC) AS d, 'ab' AS s
    UNION ALL SELECT 2, CAST(0 AS BIGNUMERIC), CAST(0 AS NUMERIC), CAST(0 AS BIGNUMERIC), CAST(NULL AS STRING)
)

SELECT 'DataCleansing parameterized types failed' AS test_name, COALESCE(e.id, x.id) AS id
FROM expected e
FULL OUTER JOIN actual x ON e.id = x.id
WHERE e.amount IS DISTINCT FROM x.amount OR e.n IS DISTINCT FROM x.n OR e.d IS DISTINCT FROM x.d
   OR e.s IS DISTINCT FROM x.s OR e.id IS NULL OR x.id IS NULL

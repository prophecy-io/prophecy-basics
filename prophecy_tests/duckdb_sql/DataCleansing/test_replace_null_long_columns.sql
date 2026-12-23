-- Test: DataCleansing macro numeric null replacement on Long and Short columns
-- Databricks schemas name BIGINT and SMALLINT columns Long and Short. DuckDB has no Byte type, so Byte is covered by the Databricks test.
-- Each NULL must become 0, non-NULL values must stay unchanged and the columns keep their integer types.

WITH test_data AS (
    SELECT 1 AS id, CAST(5 AS BIGINT) AS big_col, CAST(6 AS SMALLINT) AS small_col
    UNION ALL
    SELECT 2 AS id, CAST(NULL AS BIGINT) AS big_col, CAST(NULL AS SMALLINT) AS small_col
),

expected_result AS (
    SELECT 1 AS id, CAST(5 AS BIGINT) AS big_col, CAST(6 AS SMALLINT) AS small_col
    UNION ALL
    SELECT 2 AS id, CAST(0 AS BIGINT) AS big_col, CAST(0 AS SMALLINT) AS small_col
),

actual_result AS (
    {{ prophecy_basics.DataCleansing(
        relation_name=['test_data'],
        schema=[{"name": "id", "dataType": "Integer"}, {"name": "big_col", "dataType": "Long"}, {"name": "small_col", "dataType": "Short"}],
        modifyCase='keepOriginal',
        columnNames=['big_col', 'small_col'],
        replaceNullForNumericFields=true,
        replaceNullNumericWith=0
    ) }}
)

-- Test passes if every row and column type matches (returns 0 rows)
-- Test fails if any value or type differs or a row is missing (returns rows)
SELECT
    'DataCleansing replace nulls long columns test failed' AS test_name,
    COALESCE(expected.id, actual.id) AS id
FROM expected_result expected
FULL OUTER JOIN actual_result actual ON expected.id = actual.id
WHERE expected.big_col IS DISTINCT FROM actual.big_col
   OR expected.small_col IS DISTINCT FROM actual.small_col
   OR lower(typeof(actual.big_col)) <> 'bigint'
   OR lower(typeof(actual.small_col)) <> 'smallint'
   OR expected.id IS NULL
   OR actual.id IS NULL

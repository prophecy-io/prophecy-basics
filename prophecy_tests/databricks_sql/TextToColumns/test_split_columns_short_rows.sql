-- Test: TextToColumns macro - splitting into columns when a row has fewer tokens than requested (Databricks)
-- Under ANSI mode (the default on Databricks Runtime 17+ and serverless), reading a missing array
-- element raises INVALID_ARRAY_INDEX and fails the whole query. A short row must instead get NULL
-- in the columns it has no token for, and every source row must still be returned.
-- Returns the rows that differ from the expected result (0 rows = pass).

WITH source AS (
    SELECT 1 AS id, 'a,b,c' AS v
    UNION ALL SELECT 2, 'a'
    UNION ALL SELECT 3, ''
    UNION ALL SELECT 4, CAST(NULL AS STRING)
),
generated AS (
    {{ prophecy_basics.default__TextToColumns(['source'], 'v', ',', 'splitColumns', 3, 'Leave extra in last column', 'part', 'out', 'token') }}
),
expected AS (
    SELECT 1 AS id, 'a' AS part_1_out, 'b' AS part_2_out, 'c' AS part_3_out
    UNION ALL SELECT 2, 'a', CAST(NULL AS STRING), CAST(NULL AS STRING)
    UNION ALL SELECT 3, '', CAST(NULL AS STRING), CAST(NULL AS STRING)
    UNION ALL SELECT 4, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING)
)
SELECT e.id, 'value mismatch' AS problem
FROM expected e
LEFT JOIN generated g ON g.id = e.id
WHERE NOT (g.part_1_out <=> e.part_1_out AND g.part_2_out <=> e.part_2_out AND g.part_3_out <=> e.part_3_out)
UNION ALL
SELECT NULL, 'row count ' || CAST(COUNT(*) AS STRING) FROM generated HAVING COUNT(*) != 4

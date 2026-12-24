-- Test: UnionByName macro with a backtick inside a column name (Databricks SQL)
-- The backtick must be escaped by doubling it, including the null-filled column.

WITH input_a AS (
    SELECT 1 AS `a``b`, 10 AS other
),

input_b AS (
    SELECT 2 AS other
),

actual_result AS (
    {{ prophecy_basics.UnionByName(
        ['input_a', 'input_b'],
        [
            [{"name": "a`b", "dataType": "Integer"}, {"name": "other", "dataType": "Integer"}],
            [{"name": "other", "dataType": "Integer"}]
        ],
        'allowMissingColumns'
    ) }}
),

summary AS (
    SELECT
        COUNT(*) AS row_count,
        SUM(`a``b`) AS quoted_sum,
        SUM(other) AS other_sum
    FROM actual_result
)

-- Test passes if the summary matches (returns 0 rows)
SELECT
    'UnionByName backtick in column name test failed' AS test_name,
    row_count,
    quoted_sum,
    other_sum
FROM summary
WHERE row_count != 2
   OR quoted_sum != 1
   OR other_sum != 12

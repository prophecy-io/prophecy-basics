-- Test: WeightedAverage is NULL for a group whose weights sum to zero

WITH test_data AS (
    SELECT 'A' AS grp, 10 AS v, 0 AS w
    UNION ALL
    SELECT 'A' AS grp, 20 AS v, 0 AS w
),

actual AS (
    {{ prophecy_basics.WeightedAverage(['test_data'], 'v', 'w', 'wavg', ['grp']) }}
)

SELECT
    'WeightedAverage zero total weight test failed' AS test_name,
    COUNT(*) AS row_count,
    COUNT(wavg) AS non_null_wavg
FROM actual
HAVING COUNT(*) != 1
    OR COUNT(wavg) != 0

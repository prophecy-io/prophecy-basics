-- Test: WeightedAverage without grouping returns one row with sum(v * w) / sum(w)

WITH test_data AS (
    SELECT 10 AS v, 1 AS w
    UNION ALL
    SELECT 20 AS v, 3 AS w
    UNION ALL
    SELECT 5 AS v, 2 AS w
),

actual AS (
    {{ prophecy_basics.WeightedAverage(['test_data'], 'v', 'w', 'wavg', []) }}
)

-- 10*1 + 20*3 + 5*2 = 80, total weight = 6
SELECT
    'WeightedAverage whole table test failed' AS test_name,
    COUNT(*) AS row_count,
    MAX(wavg) AS wavg
FROM actual
HAVING COUNT(*) != 1
    OR MAX(ABS(wavg - 80.0 / 6)) > 1e-9

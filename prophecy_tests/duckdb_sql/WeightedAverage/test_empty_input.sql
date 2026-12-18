-- Test: WeightedAverage on empty input returns one NULL row without grouping and no rows with grouping

WITH test_data AS (
    SELECT 'A' AS grp, 10 AS v, 1 AS w
    WHERE 1 = 0
),

ungrouped AS (
    {{ prophecy_basics.WeightedAverage(['test_data'], 'v', 'w', 'wavg', []) }}
),

grouped AS (
    {{ prophecy_basics.WeightedAverage(['test_data'], 'v', 'w', 'wavg', ['grp']) }}
)

SELECT
    'WeightedAverage ungrouped empty input test failed' AS test_name,
    COUNT(*) AS row_count,
    COUNT(wavg) AS non_null_wavg
FROM ungrouped
HAVING COUNT(*) != 1
    OR COUNT(wavg) != 0

UNION ALL

SELECT
    'WeightedAverage grouped empty input test failed' AS test_name,
    COUNT(*) AS row_count,
    0 AS non_null_wavg
FROM grouped
HAVING COUNT(*) != 0

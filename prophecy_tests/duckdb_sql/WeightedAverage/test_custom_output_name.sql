-- Test: WeightedAverage names the output column exactly as requested, even with a space

WITH test_data AS (
    SELECT 10 AS v, 1 AS w
),

actual AS (
    {{ prophecy_basics.WeightedAverage(['test_data'], 'v', 'w', 'avg price', []) }}
)

SELECT
    'WeightedAverage custom output name test failed' AS test_name,
    "avg price" AS actual_value
FROM actual
WHERE "avg price" IS DISTINCT FROM 10

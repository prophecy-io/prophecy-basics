-- Test: WeightedAverage with a group column returns one row per group, including a NULL group

WITH test_data AS (
    SELECT 'A' AS grp, 10 AS v, 1 AS w
    UNION ALL
    SELECT 'A' AS grp, 20 AS v, 3 AS w
    UNION ALL
    SELECT 'B' AS grp, 5 AS v, 2 AS w
    UNION ALL
    SELECT NULL AS grp, 7 AS v, 1 AS w
),

expected AS (
    SELECT 'A' AS grp, 17.5 AS wavg, TRUE AS is_expected
    UNION ALL
    SELECT 'B' AS grp, 5.0 AS wavg, TRUE AS is_expected
    UNION ALL
    SELECT NULL AS grp, 7.0 AS wavg, TRUE AS is_expected
),

actual AS (
    SELECT *, TRUE AS is_actual
    FROM (
        {{ prophecy_basics.WeightedAverage(['test_data'], 'v', 'w', 'wavg', ['grp']) }}
    )
)

SELECT
    'WeightedAverage per group test failed' AS test_name,
    COALESCE(expected.grp, actual.grp) AS grp,
    expected.wavg AS expected_wavg,
    actual.wavg AS actual_wavg
FROM expected
FULL OUTER JOIN actual
    ON expected.grp IS NOT DISTINCT FROM actual.grp
WHERE expected.is_expected IS NULL
    OR actual.is_actual IS NULL
    OR ABS(expected.wavg - actual.wavg) > 1e-9

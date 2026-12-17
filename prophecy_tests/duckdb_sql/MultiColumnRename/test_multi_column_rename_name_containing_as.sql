-- Given a column named "x AS y" that is selected, when prefix p_ is added, then it is renamed to "p_x AS y"

WITH test_data AS (
    SELECT 1 AS id, 7 AS "x AS y"
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['x AS y'], 'editPrefixSuffix', ['id', 'x AS y'], 'Prefix', 'p_') }}
)

SELECT
    'MultiColumnRename name containing AS test failed' AS test_name,
    *
FROM actual_result
WHERE NOT (id = 1 AND "p_x AS y" = 7)

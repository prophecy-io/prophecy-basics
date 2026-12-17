-- Given columns id and age with AGE selected, when prefix p_ is added, then age is still renamed to p_AGE

WITH test_data AS (
    SELECT 1 AS id, 30 AS age
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['AGE'], 'editPrefixSuffix', ['id', 'age'], 'Prefix', 'p_') }}
)

SELECT
    'MultiColumnRename selected name in other case test failed' AS test_name,
    *
FROM actual_result
WHERE NOT (id = 1 AND "p_AGE" = 30)

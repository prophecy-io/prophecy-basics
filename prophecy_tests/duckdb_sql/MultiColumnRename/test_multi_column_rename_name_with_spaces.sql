-- Given a column named " a " with leading and trailing spaces and a column b, when prefix p_ is added to " a ", then the output is "p_ a "=1 and b=2

WITH test_data AS (
    SELECT 1 AS " a ", 2 AS b
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', [' a '], 'editPrefixSuffix', ['" a "', 'b'], 'Prefix', 'p_') }}
)

SELECT
    'MultiColumnRename name with spaces test failed' AS test_name,
    *
FROM actual_result
WHERE NOT ("p_ a " = 1 AND b = 2)

-- Given two columns, when upper(column_value) is applied to one, then only that column changes and column order is kept

WITH test_data AS (
    SELECT 'abc' AS a, 'xyz' AS b
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit(['test_data'], "upper(column_value)", ['a', 'b'], ['a'], false, 'Prefix', '') }}
)

SELECT
    'MultiColumnEdit in-place test failed' AS test_name,
    a,
    b
FROM actual_result
WHERE a != 'ABC' OR b != 'xyz'

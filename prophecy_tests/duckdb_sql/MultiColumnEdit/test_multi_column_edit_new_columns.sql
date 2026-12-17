-- Test: MultiColumnEdit with changeOutputFieldName keeps the input columns and appends the new one

WITH test_data AS (
    SELECT 1 AS x, 'a' AS y
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit('test_data', 'column_value + 100', ['x', 'y'], ['x'], true, 'prefix', 'new_') }}
)

-- Test passes if the columns are x, y, new_x and new_x is x + 100 (returns 0 rows)
SELECT
    'MultiColumnEdit new column test failed' AS test_name,
    actual.*
FROM actual_result actual
WHERE (SELECT list(column_name) FROM (DESCRIBE SELECT * FROM actual_result)) != ['x', 'y', 'new_x']
   OR actual.x != 1
   OR actual.y != 'a'
   OR actual.new_x != 101

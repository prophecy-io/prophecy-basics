-- Given a column named it's, when advanced rename uses concat(column_name,'_x'), then the output column is "it's_x" with the original value.

WITH test_data AS (
    SELECT 1 AS "it's"
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ["it's"], 'advancedRename', ["it's"], '', '', "concat(column_name,'_x')") }}
)

SELECT 'test_multi_column_rename_advanced_apostrophe failed' AS test_name, "it's_x"
FROM actual_result
WHERE "it's_x" != 1

-- Given columns "First Name" and "order", when advanced rename uses concat(column_name,'_x'), then the output columns are "First Name_x" and "order_x" with the original values.

WITH test_data AS (
    SELECT 1 AS "First Name", 2 AS "order"
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['First Name', 'order'], 'advancedRename', ['First Name', 'order'], '', '', "concat(column_name,'_x')") }}
)

SELECT 'test_multi_column_rename_advanced_space_and_keyword failed' AS test_name, "First Name_x", "order_x"
FROM actual_result
WHERE "First Name_x" != 1 OR "order_x" != 2

-- Given a column age, when advanced rename uses concat(column_name, '''s'), then the output column is "age's" with the original values.

WITH test_data AS (
    SELECT 1 AS id, 50 AS age
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['age'], 'advancedRename', ['id', 'age'], '', '', "concat(column_name, '''s')") }}
)

SELECT 'test_multi_column_rename_advanced_apostrophe_in_new_name failed' AS test_name, id, "age's"
FROM actual_result
WHERE id != 1 OR "age's" != 50

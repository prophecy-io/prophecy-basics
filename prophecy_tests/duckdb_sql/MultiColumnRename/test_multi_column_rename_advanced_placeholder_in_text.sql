-- Given a column age, when advanced rename uses concat(column_name,'_column_name'), then only the word column_name is replaced and the output column is age_column_name with the original value.

WITH test_data AS (
    SELECT 1 AS age
),

actual_result AS (
    {{ prophecy_basics.MultiColumnRename('test_data', ['age'], 'advancedRename', ['age'], '', '', "concat(column_name,'_column_name')") }}
)

SELECT 'test_multi_column_rename_advanced_placeholder_in_text failed' AS test_name, age_column_name
FROM actual_result
WHERE age_column_name != 1

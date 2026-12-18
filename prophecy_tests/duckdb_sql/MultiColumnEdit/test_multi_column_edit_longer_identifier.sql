-- Given a column called column_value_flag, when the expression refers to it next to column_value, then only the whole word column_value is replaced

WITH test_data AS (
    SELECT 'abc' AS v, true AS column_value_flag
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit(['test_data'], "case when column_value_flag then upper(column_value) else column_value end", ['v', 'column_value_flag'], ['v'], false, 'Prefix', '') }}
)

SELECT
    'MultiColumnEdit longer identifier test failed' AS test_name,
    v,
    column_value_flag
FROM actual_result
WHERE v != 'ABC' OR column_value_flag != true

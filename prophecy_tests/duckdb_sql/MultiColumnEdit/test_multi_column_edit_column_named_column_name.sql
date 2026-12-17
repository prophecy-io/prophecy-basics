-- Given an input column literally named column_name, when upper(column_value) is applied to it, then its value is upper-cased

WITH test_data AS (
    SELECT 'abc' AS column_name
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit(['test_data'], "upper(column_value)", ['column_name'], ['column_name'], false, 'Prefix', '') }}
)

SELECT
    'MultiColumnEdit column named column_name test failed' AS test_name,
    column_name
FROM actual_result
WHERE column_name != 'ABC'

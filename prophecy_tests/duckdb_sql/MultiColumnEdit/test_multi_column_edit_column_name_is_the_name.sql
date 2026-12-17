-- Given a column country holding usa, when concat(column_name, '=', column_value) is applied with prefix n_, then column_name is the text country, not the value

WITH test_data AS (
    SELECT 'usa' AS country
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit(['test_data'], "concat(column_name, '=', column_value)", ['country'], ['country'], true, 'Prefix', 'n_') }}
)

SELECT
    'MultiColumnEdit column_name is the column name test failed' AS test_name,
    n_country
FROM actual_result
WHERE n_country != 'country=usa'

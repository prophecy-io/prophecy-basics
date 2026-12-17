-- Given a column COUNTRY holding usa, when concat(column_name, '=', column_value) is applied with prefix N_, then column_name is the text COUNTRY, not the value
-- Snowflake stores unquoted names in upper case, and the macro quotes the names it is given

WITH test_data AS (
    SELECT 'usa' AS COUNTRY
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit(['test_data'], "concat(column_name, '=', column_value)", ['COUNTRY'], ['COUNTRY'], true, 'Prefix', 'N_') }}
)

SELECT
    'MultiColumnEdit column_name is the column name test failed' AS test_name,
    N_COUNTRY
FROM actual_result
WHERE N_COUNTRY != 'COUNTRY=usa'

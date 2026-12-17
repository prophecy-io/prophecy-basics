-- Given a column whose name contains a single quote, when column_name is selected into a new column, then its value is that name

WITH test_data AS (
    SELECT 'x' AS "it's"
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit(['test_data'], "column_name", ["it's"], ["it's"], true, 'Prefix', 'n_') }}
)

SELECT
    'MultiColumnEdit column_name with a quote test failed' AS test_name,
    "n_it's"
FROM actual_result
WHERE "n_it's" != 'it''s'

-- Test: MultiColumnEdit with a suffix containing an apostrophe
-- The call is the text the gem generates for suffix _o' (the apostrophe is escaped in the Jinja string literal)

WITH test_data AS (
    SELECT 'abc' AS x
),

actual_result AS (
    {{ prophecy_basics.MultiColumnEdit('test_data', "upper(column_value)", ['x'], ['x'], true, 'Suffix', '_o\'') }}
),

expected_result AS (
    SELECT 'abc' AS x, 'ABC' AS "x_o'"
)

SELECT * FROM (
    SELECT * FROM actual_result EXCEPT SELECT * FROM expected_result
    UNION ALL
    SELECT * FROM expected_result EXCEPT SELECT * FROM actual_result
)

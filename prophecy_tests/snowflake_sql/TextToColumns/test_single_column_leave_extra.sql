-- Test: TextToColumns (Snowflake), one column with "Leave extra in last column" keeps the whole value,
-- including values that contain no delimiter. A NULL value stays NULL.

WITH test_data AS (
    SELECT 'abc' AS V
    UNION ALL SELECT ''
    UNION ALL SELECT NULL
),

actual_result AS (
    {{ prophecy_basics.TextToColumns('test_data', 'V', ',', 'splitColumns', 1, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
)

SELECT V, {{ prophecy_basics.quote_identifier('root_1_generated') }} AS actual
FROM actual_result
WHERE {{ prophecy_basics.quote_identifier('root_1_generated') }} IS DISTINCT FROM V

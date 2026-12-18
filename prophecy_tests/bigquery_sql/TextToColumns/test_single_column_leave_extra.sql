-- Test: TextToColumns (BigQuery), one column with "Leave extra in last column" keeps the whole value,
-- including values that contain no delimiter. A NULL value stays NULL.

WITH test_data AS (
    SELECT 'abc' AS v
    UNION ALL SELECT ''
    UNION ALL SELECT NULL
),

actual_result AS (
    {{ prophecy_basics.TextToColumns('test_data', 'v', ',', 'splitColumns', 1, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
)

SELECT v, `root_1_generated` AS actual
FROM actual_result
WHERE `root_1_generated` IS DISTINCT FROM v

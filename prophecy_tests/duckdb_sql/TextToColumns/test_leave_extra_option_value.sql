-- Test: both spellings of the Extra Characters option keep the extra text in the last column

WITH test_data AS (
    SELECT 'a,b,c,d' AS v
),

expected_result AS (
    SELECT 'b,c,d' AS expected_second
),

from_option_value AS (
    {{ prophecy_basics.TextToColumns('test_data', 'v', ',', 'splitColumns', 2, 'leaveExtraCharLastCol', 'root', 'generated', 'generated_column') }}
),

from_default AS (
    {{ prophecy_basics.TextToColumns('test_data', 'v', ',', 'splitColumns', 2, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
)

SELECT 'option_value' AS source, o.root_2_generated AS actual, e.expected_second
FROM from_option_value o CROSS JOIN expected_result e
WHERE o.root_2_generated IS DISTINCT FROM e.expected_second
UNION ALL
SELECT 'default' AS source, d.root_2_generated AS actual, e.expected_second
FROM from_default d CROSS JOIN expected_result e
WHERE d.root_2_generated IS DISTINCT FROM e.expected_second

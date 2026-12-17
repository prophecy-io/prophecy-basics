-- Test: TextToColumns when the input already has a column named "tokens"
-- The macro's helper column must not collide with it; the user's column stays unchanged

WITH test_data AS (
    SELECT 'a,b,c' AS v, 'keep me' AS tokens
),

actual_result AS (
    {{ prophecy_basics.TextToColumns('test_data', 'v', ',', 'splitColumns', 2, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
)

SELECT 'input column named tokens was not preserved' AS test_name
FROM actual_result
WHERE tokens IS DISTINCT FROM 'keep me'
   OR v IS DISTINCT FROM 'a,b,c'
   OR root_1_generated IS DISTINCT FROM 'a'
   OR root_2_generated IS DISTINCT FROM 'b,c'

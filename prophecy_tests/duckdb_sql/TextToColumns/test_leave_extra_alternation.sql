-- Test: leave-extra last column with a top-level alternation delimiter (';|,')

WITH test_data AS (
    SELECT 1 AS id, 'a,b;c' AS v
    UNION ALL
    SELECT 2 AS id, 'a; b;c;d' AS v
),

actual_two AS (
    SELECT id, root_1_generated AS c1, root_2_generated AS c2
    FROM (
        {{ prophecy_basics.TextToColumns('test_data', 'v', ';|,', 'splitColumns', 2, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
    )
    WHERE id = 1
),

actual_three AS (
    SELECT id, root_2_generated AS c2, root_3_generated AS c3
    FROM (
        {{ prophecy_basics.TextToColumns('test_data', 'v', '\s|;', 'splitColumns', 3, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
    )
    WHERE id = 2
)

SELECT 'two_columns' AS failed_case FROM actual_two WHERE c1 IS DISTINCT FROM 'a' OR c2 IS DISTINCT FROM 'b;c'
UNION ALL
SELECT 'three_columns' FROM actual_three WHERE c2 IS DISTINCT FROM '' OR c3 IS DISTINCT FROM 'b;c;d'

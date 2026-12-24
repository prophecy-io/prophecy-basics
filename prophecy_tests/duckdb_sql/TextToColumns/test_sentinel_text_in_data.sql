-- Test: data that contains the text %%DELIM%% is not treated as a delimiter

WITH test_data AS (
    SELECT 'x;%%DELIM%%y;z' AS v
),

columns_result AS (
    SELECT root_1_generated AS c1, root_2_generated AS c2, root_3_generated AS c3
    FROM (
        {{ prophecy_basics.TextToColumns('test_data', 'v', ';', 'splitColumns', 3, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
    )
),

rows_result AS (
    SELECT list(generated_column ORDER BY generated_column) AS parts
    FROM (
        {{ prophecy_basics.TextToColumns('test_data', 'v', ';', 'splitRows', 3, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
    )
)

SELECT 'split_columns' AS failed_case FROM columns_result
WHERE c1 IS DISTINCT FROM 'x' OR c2 IS DISTINCT FROM '%%DELIM%%y' OR c3 IS DISTINCT FROM 'z'
UNION ALL
SELECT 'split_rows' FROM rows_result
WHERE parts IS DISTINCT FROM ['%%DELIM%%y', 'x', 'z']

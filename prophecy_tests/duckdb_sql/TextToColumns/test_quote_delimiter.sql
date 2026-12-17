-- Test: TextToColumns with a single quote as the delimiter
-- The delimiter must be SQL-escaped, so splitting "O'Brien'Smith" on ' works in both modes

WITH test_data AS (
    SELECT 'O''Brien''Smith' AS v
),

split_columns AS (
    {{ prophecy_basics.TextToColumns('test_data', 'v', "'", 'splitColumns', 2, 'Leave extra in last column', 'root', 'generated', 'generated_column') }}
),

split_rows AS (
    {{ prophecy_basics.TextToColumns('test_data', 'v', "'", 'splitRows', 2, 'Leave extra in last column', 'root', 'generated', 'part') }}
),

column_failures AS (
    SELECT 'split columns on a quote delimiter failed' AS test_name
    FROM split_columns
    WHERE root_1_generated IS DISTINCT FROM 'O'
       OR root_2_generated IS DISTINCT FROM 'Brien''Smith'
),

row_failures AS (
    SELECT 'split rows on a quote delimiter failed' AS test_name
    FROM (SELECT list(part ORDER BY part) AS parts FROM split_rows)
    WHERE parts != ['Brien', 'O', 'Smith']
)

SELECT * FROM column_failures
UNION ALL
SELECT * FROM row_failures

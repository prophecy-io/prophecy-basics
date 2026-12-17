-- Equal Sum keeps rows whose group-by value is NULL

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, 10.0 AS amt
    UNION ALL SELECT 2, 'a', 5.0
    UNION ALL SELECT 3, NULL, 5.0
    UNION ALL SELECT 4, NULL, 7.0
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '2', 'amt',
            [],
            ['g'], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
)

SELECT 'expected 4 rows with 2 NULL-group rows' AS problem, count(*) AS total_rows, count(*) FILTER (WHERE g IS NULL) AS null_group_rows
FROM actual
HAVING count(*) != 4 OR count(*) FILTER (WHERE g IS NULL) != 2

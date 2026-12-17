-- Equal Sum puts every row of a group whose measure totals zero into tile 1

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, 0.0 AS amt
    UNION ALL SELECT 2, 'a', 0.0
    UNION ALL SELECT 3, 'b', 3.0
    UNION ALL SELECT 4, 'b', 4.0
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '2', 'amt',
            [],
            ['g'], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
)

SELECT 'expected 4 rows, both group a rows in tile 1' AS problem, count(*) AS total_rows, count(*) FILTER (WHERE g = 'a' AND Tile_Num = 1) AS a_rows_in_tile_1
FROM actual
HAVING count(*) != 4 OR count(*) FILTER (WHERE g = 'a' AND Tile_Num = 1) != 2

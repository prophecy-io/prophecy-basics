-- Equal Sum keeps rows whose measure is NULL, even when they sort before the first value

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, CAST(NULL AS DOUBLE) AS amt
    UNION ALL SELECT 2, 'a', 10.0
    UNION ALL SELECT 3, 'a', 5.0
    UNION ALL SELECT 4, 'a', 7.0
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '2', 'amt',
            [{'expression': {'expression': 'id', 'format': 'sql'}, 'sortType': 'asc'}],
            ['g'], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
)

SELECT 'expected 4 rows, tiles 1..2, NULL-amt row in tile 1' AS problem, count(*) AS total_rows, min(Tile_Num) AS min_tile, max(Tile_Num) AS max_tile
FROM actual
HAVING count(*) != 4
    OR min(Tile_Num) != 1
    OR max(Tile_Num) != 2
    OR count(*) FILTER (WHERE amt IS NULL AND Tile_Num = 1) != 1

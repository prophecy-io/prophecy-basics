-- Equal Sum on ordinary data (no NULLs, positive amounts, two groups, no running total exactly on a tile boundary) keeps its tile layout

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, 10.0 AS amt
    UNION ALL SELECT 2, 'a', 20.0
    UNION ALL SELECT 3, 'a', 30.0
    UNION ALL SELECT 4, 'a', 40.0
    UNION ALL SELECT 5, 'a', 51.0
    UNION ALL SELECT 6, 'b', 5.0
    UNION ALL SELECT 7, 'b', 5.0
    UNION ALL SELECT 8, 'b', 90.0
    UNION ALL SELECT 9, 'b', 15.0
),

actual AS (
    SELECT id, Tile_Num, tile_sum, Tile_SequenceNum FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '3', 'amt',
            [{'expression': {'expression': 'id', 'format': 'sql'}, 'sortType': 'asc'}],
            ['g'], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
),

expected AS (
    SELECT 1 AS id, 1 AS Tile_Num, 30.0 AS tile_sum, 1 AS Tile_SequenceNum
    UNION ALL SELECT 2, 1, 30.0, 2
    UNION ALL SELECT 3, 2, 70.0, 1
    UNION ALL SELECT 4, 2, 70.0, 2
    UNION ALL SELECT 5, 3, 51.0, 1
    UNION ALL SELECT 6, 1, 10.0, 1
    UNION ALL SELECT 7, 1, 10.0, 2
    UNION ALL SELECT 8, 2, 105.0, 1
    UNION ALL SELECT 9, 2, 105.0, 2
)

SELECT 'missing' AS problem, * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
SELECT 'unexpected' AS problem, * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)

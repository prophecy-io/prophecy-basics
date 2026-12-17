-- Equal Sum puts every row of a group whose measure totals zero into tile 1; other groups are tiled as usual

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, CAST(0.0 AS DOUBLE) AS amt
    UNION ALL SELECT 2, 'a', CAST(0.0 AS DOUBLE)
    UNION ALL SELECT 3, 'b', CAST(3.0 AS DOUBLE)
    UNION ALL SELECT 4, 'b', CAST(4.0 AS DOUBLE)
),

actual AS (
    SELECT id, Tile_Num, tile_sum, Tile_SequenceNum FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '2', 'amt',
            [],
            ['g'], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
),

expected AS (
    SELECT 1 AS id, 1 AS Tile_Num, CAST(0.0 AS DOUBLE) AS tile_sum, 1 AS Tile_SequenceNum
    UNION ALL SELECT 2, 1, CAST(0.0 AS DOUBLE), 2
    UNION ALL SELECT 3, 1, CAST(3.0 AS DOUBLE), 1
    UNION ALL SELECT 4, 2, CAST(4.0 AS DOUBLE), 1
)

SELECT 'missing' AS problem, * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
SELECT 'unexpected' AS problem, * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)

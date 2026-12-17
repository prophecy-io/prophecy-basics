-- Equal Sum: rows with an empty measure that sort before the first measured row are kept in tile 1,
-- even when the first measured row alone would already start in tile 2; the measured rows follow as tile 2

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, CAST(NULL AS DOUBLE) AS amt
    UNION ALL SELECT 2, 'a', CAST(100.0 AS DOUBLE)
    UNION ALL SELECT 3, 'a', CAST(1.0 AS DOUBLE)
    UNION ALL SELECT 4, 'a', CAST(1.0 AS DOUBLE)
),

actual AS (
    SELECT id, Tile_Num, tile_sum, Tile_SequenceNum FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '2', 'amt',
            [{'expression': {'expression': 'id', 'format': 'sql'}, 'sortType': 'asc'}],
            [], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
),

expected AS (
    SELECT 1 AS id, 1 AS Tile_Num, CAST(NULL AS DOUBLE) AS tile_sum, 1 AS Tile_SequenceNum
    UNION ALL SELECT 2, 2, CAST(102.0 AS DOUBLE), 1
    UNION ALL SELECT 3, 2, CAST(102.0 AS DOUBLE), 2
    UNION ALL SELECT 4, 2, CAST(102.0 AS DOUBLE), 3
)

SELECT 'missing' AS problem, * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
SELECT 'unexpected' AS problem, * FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected)

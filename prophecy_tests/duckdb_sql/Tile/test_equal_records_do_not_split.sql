-- Equal records with 3 tiles: rows sharing a do-not-split value stay in the same tile.

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g
    UNION ALL SELECT 2, 'a'
    UNION ALL SELECT 3, 'b'
    UNION ALL SELECT 4, 'b'
    UNION ALL SELECT 5, 'c'
    UNION ALL SELECT 6, 'c'
),

expected AS (
    SELECT 1 AS id, 1 AS tile_num, 2 AS record_count, 1 AS sequence_num
    UNION ALL SELECT 2, 1, 2, 2
    UNION ALL SELECT 3, 2, 2, 1
    UNION ALL SELECT 4, 2, 2, 2
    UNION ALL SELECT 5, 3, 2, 1
    UNION ALL SELECT 6, 3, 2, 2
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"}]',
            'equal_records_tile', '3', '',
            [{'expression': {'expression': 'id', 'format': 'sql'}, 'sortType': 'asc'}],
            [], '', 'no_output_column_smartTile', [], '', '', ['g']) }}
    ) q
)

SELECT e.id, e.tile_num AS expected_tile, a.Tile_Num AS actual_tile,
       e.record_count AS expected_count, a.Tile_RecordCount AS actual_count
FROM expected e
LEFT JOIN actual a ON a.id = e.id
WHERE a.id IS NULL
   OR a.Tile_Num != e.tile_num
   OR a.Tile_RecordCount != e.record_count
   OR a.Tile_SequenceNum != e.sequence_num

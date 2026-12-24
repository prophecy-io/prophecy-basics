-- Smart tile rounds the z-score, so tiles go beyond -1/0/1 and carry a name.
-- Verbose output appends the value range (truncated to 2 decimals here); plain output is the name only.

WITH test_data AS (
    SELECT 1 AS id, 50 AS v
    UNION ALL SELECT 2, 50
    UNION ALL SELECT 3, 50
    UNION ALL SELECT 4, 50
    UNION ALL SELECT 5, 50
    UNION ALL SELECT 6, 50
    UNION ALL SELECT 7, 20
    UNION ALL SELECT 8, 30
    UNION ALL SELECT 9, 40
    UNION ALL SELECT 10, 60
    UNION ALL SELECT 11, 80
    UNION ALL SELECT 12, 100
    UNION ALL SELECT 13, 200
    UNION ALL SELECT 14, 300
),

expected AS (
    SELECT 1 AS id, 0 AS tile_num, 'Average' AS name, 'Average (42.31 to 119.11)' AS verbose_name
    UNION ALL SELECT 2, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 3, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 4, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 5, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 6, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 7, -1, 'Below Average', 'Below Average (-34.49 to 42.31)'
    UNION ALL SELECT 8, -1, 'Below Average', 'Below Average (-34.49 to 42.31)'
    UNION ALL SELECT 9, -1, 'Below Average', 'Below Average (-34.49 to 42.31)'
    UNION ALL SELECT 10, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 11, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 12, 0, 'Average', 'Average (42.31 to 119.11)'
    UNION ALL SELECT 13, 2, 'High', 'High (195.92 to 272.73)'
    UNION ALL SELECT 14, 3, 'Extremely High', 'Extremely High (272.73 to 349.54)'
),

verbose_out AS (
    SELECT id, Tile_Num, regexp_replace(SmartTile_Num, '(-?[0-9]+\.[0-9]{2})[0-9]*', '\1', 'g') AS label
    FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"v","dataType":"Integer"}]',
            'smart_tile', '', '', [], [], 'v', 'output_verbose_column_smartTile', [], '', '', []) }}
    ) q
),

named_out AS (
    SELECT id, Tile_Num, SmartTile_Num AS label
    FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"v","dataType":"Integer"}]',
            'smart_tile', '', '', [], [], 'v', 'output_column_smartTile', [], '', '', []) }}
    ) q
)

SELECT 'verbose' AS output_method, e.id, e.tile_num AS expected_tile, a.Tile_Num AS actual_tile,
       e.verbose_name AS expected_label, a.label AS actual_label
FROM expected e
LEFT JOIN verbose_out a ON a.id = e.id
WHERE a.id IS NULL OR a.Tile_Num != e.tile_num OR a.label != e.verbose_name

UNION ALL

SELECT 'named', e.id, e.tile_num, a.Tile_Num, e.name, a.label
FROM expected e
LEFT JOIN named_out a ON a.id = e.id
WHERE a.id IS NULL OR a.Tile_Num != e.tile_num OR a.label != e.name

WITH test_data AS (
    SELECT 1 AS id, CAST(100.0000001 AS DOUBLE) AS amt
    UNION ALL SELECT 2, CAST(16777217.0 AS DOUBLE)
    UNION ALL SELECT 3, CAST(100.0 AS DOUBLE)
    UNION ALL SELECT 4, CAST(5.0 AS DOUBLE)
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(
            ['test_data'],
            '[{"name":"id","dataType":"Integer"},{"name":"amt","dataType":"Double"}]',
            'manual_tile',
            '',
            '',
            [{'expression': {'expression': 'id', 'format': 'sql'}, 'sortType': 'asc'}],
            [],
            '',
            '',
            [],
            'amt',
            '100,16777216',
            []
        ) }}
    ) q
),

expected AS (
    SELECT 1 AS id, 2 AS expected_tile
    UNION ALL SELECT 2, 3
    UNION ALL SELECT 3, 1
    UNION ALL SELECT 4, 1
)

SELECT
    expected.id,
    expected.expected_tile,
    actual.Tile_Num AS actual_tile
FROM expected
LEFT JOIN actual ON expected.id = actual.id
WHERE actual.Tile_Num IS NULL OR actual.Tile_Num != expected.expected_tile

WITH test_data AS (
    SELECT 1 AS id, CAST(9007199254740993 AS BIGINT) AS amt
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(
            ['test_data'],
            '[{"name":"id","dataType":"Integer"},{"name":"amt","dataType":"Long"}]',
            'manual_tile',
            '',
            '',
            [{'expression': {'expression': 'id', 'format': 'sql'}, 'sortType': 'asc'}],
            [],
            '',
            '',
            [],
            'amt',
            '9007199254740993',
            []
        ) }}
    ) q
),

expected AS (
    SELECT 1 AS id, 1 AS expected_tile
)

SELECT
    expected.id,
    expected.expected_tile,
    actual.Tile_Num AS actual_tile
FROM expected
LEFT JOIN actual ON expected.id = actual.id
WHERE actual.Tile_Num IS NULL OR actual.Tile_Num != expected.expected_tile

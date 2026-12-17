-- Equal Sum with two group-by columns produces valid SQL and keeps every row

WITH test_data AS (
    SELECT 1 AS id, 'a' AS g, 10.0 AS amt
    UNION ALL SELECT 2, 'a', 5.0
    UNION ALL SELECT 3, 'b', 5.0
    UNION ALL SELECT 4, 'b', 7.0
),

actual AS (
    SELECT * FROM (
        {{ prophecy_basics.Tile(['test_data'], '[{"name":"id","dataType":"Integer"},{"name":"g","dataType":"String"},{"name":"amt","dataType":"Double"}]', 'equal_sum_tile', '2', 'amt',
            [],
            ['g', 'id'], '', 'no_output_column_smartTile', [], '', '', []) }}
    ) q
)

SELECT 'expected 4 rows' AS problem, count(*) AS total_rows
FROM actual
HAVING count(*) != 4

-- Tile manual: column names already wrapped in the adapter's quote character are used as given
WITH test_data AS (
    SELECT 1 AS "my id", 10.0 AS amount
    UNION ALL
    SELECT 2 AS "my id", 20.0 AS amount
    UNION ALL
    SELECT 3 AS "my id", 30.0 AS amount
    UNION ALL
    SELECT 4 AS "my id", 40.0 AS amount
),
actual AS (SELECT * FROM (
    {{ prophecy_basics.Tile(['test_data'], '[{"name":"my id","dataType":"Integer"},{"name":"amount","dataType":"Double"}]', 'manual_tile', '', '', [], ['"my id"'], '', 'no_output_column_smartTile', [], '"my id"', '2,3', []) }}
) q)

SELECT 'Tile with already quoted column names failed' AS test_name, count(*) AS row_count
FROM actual
HAVING count(*) != 4 OR count(Tile_Num) != 4

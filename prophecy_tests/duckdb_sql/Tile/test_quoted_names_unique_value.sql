-- Tile unique_value: input columns `my id`, `order` and `Feb' 24` need quoting in every method
WITH test_data AS (
    SELECT 1 AS "my id", 'a' AS "order", 10.0 AS "Feb' 24"
    UNION ALL
    SELECT 2 AS "my id", 'a' AS "order", 20.0 AS "Feb' 24"
    UNION ALL
    SELECT 3 AS "my id", 'b' AS "order", 30.0 AS "Feb' 24"
    UNION ALL
    SELECT 4 AS "my id", 'b' AS "order", 40.0 AS "Feb' 24"
),
actual AS (SELECT * FROM (
    {{ prophecy_basics.Tile(['test_data'], '[{"name":"my id","dataType":"Integer"},{"name":"order","dataType":"String"},{"name":"Feb\' 24","dataType":"Double"}]', 'unique_value_tile', '', "", [], ['order'], "", 'no_output_column_smartTile', ['my id', 'order'], "", "", []) }}
) q)

SELECT 'Tile unique_value with quoted column names failed' AS test_name, count(*) AS row_count
FROM actual
HAVING count(*) != 4 OR count(Tile_Num) != 4

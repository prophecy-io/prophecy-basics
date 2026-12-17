-- Tile equal_sum: input columns `my id`, `order` and `Feb' 24` need quoting in every method
{% set orderBy = [{'expression': {'expression': '"my id"', 'format': 'sql'}, 'sortType': 'asc'}] %}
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
    {{ prophecy_basics.Tile(['test_data'], '[{"name":"my id","dataType":"Integer"},{"name":"order","dataType":"String"},{"name":"Feb\' 24","dataType":"Double"}]', 'equal_sum_tile', '2', "Feb' 24", orderBy, ['order'], "", 'no_output_column_smartTile', [], "", "10", []) }}
) q)

SELECT 'Tile equal_sum with quoted column names failed' AS test_name, count(*) AS row_count
FROM actual
HAVING count(*) != 4 OR count(Tile_Num) != 4

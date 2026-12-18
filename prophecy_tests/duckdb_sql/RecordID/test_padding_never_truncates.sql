-- Test: RecordID string ids are padded to the requested size but never truncated
-- Each check returns a row only on failure. IDs are compared as sets because the
-- row order produced by "order by 1" is arbitrary.

WITH test_data AS (
    SELECT 'a' AS name
    UNION ALL
    SELECT 'b' AS name
),

test_data_three AS (
    SELECT 'a' AS name
    UNION ALL
    SELECT 'b' AS name
    UNION ALL
    SELECT 'c' AS name
),

ids_grow_past_size_default AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'string', 6, 999999, 'tableLevel', 'last_column', [], []) }}
),

ids_grow_past_small_size AS (
    {{ prophecy_basics.RecordID(['test_data_three'], 'incremental_id', 'rid', 'string', 3, 998, 'tableLevel', 'last_column', [], []) }}
),

size_zero AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'string', 0, 1000, 'tableLevel', 'last_column', [], []) }}
),

default_padding AS (
    {{ prophecy_basics.RecordID(['test_data'], 'incremental_id', 'rid', 'string', 6, 1000, 'tableLevel', 'last_column', [], []) }}
)

SELECT 'start 999999, size 6: ids are 999999 and 1000000, all distinct' AS test_name
FROM ids_grow_past_size_default
HAVING count(*) != 2
    OR count(DISTINCT rid) != 2
    OR count(*) FILTER (WHERE rid IN ('999999', '1000000')) != 2

UNION ALL

SELECT 'start 998, size 3: ids are 998, 999 and 1000' AS test_name
FROM ids_grow_past_small_size
HAVING count(*) != 3
    OR count(DISTINCT rid) != 3
    OR count(*) FILTER (WHERE rid IN ('998', '999', '1000')) != 3

UNION ALL

SELECT 'size 0: ids are not padded or blanked' AS test_name
FROM size_zero
HAVING count(*) != 2
    OR count(DISTINCT rid) != 2
    OR count(*) FILTER (WHERE rid IN ('1000', '1001')) != 2

UNION ALL

SELECT 'start 1000, size 6: ids are still zero-padded' AS test_name
FROM default_padding
HAVING count(*) != 2
    OR count(DISTINCT rid) != 2
    OR count(*) FILTER (WHERE rid IN ('001000', '001001')) != 2

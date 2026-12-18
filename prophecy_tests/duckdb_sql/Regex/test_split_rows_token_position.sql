-- Test: Regex tokenize splitRows numbers token_position per source row
-- Given two rows (ids 2 and 4) holding the same value 'x,y'
-- Expected: each id gets positions 1 and 2 with tokens x and y

WITH src AS (
    SELECT 2 AS id, 'x,y' AS text
    UNION ALL
    SELECT 4 AS id, 'x,y' AS text
),

actual AS (
    {{ prophecy_basics.Regex(['src'], [], '', 'text', '[^,]+', 'tokenize', false, false, '', false, 'splitRows', 3, 'dropExtraWithoutWarning', 'tok', 'm', false, '_r') }}
),

expected AS (
    SELECT 2 AS id, 1 AS token_position, 'x' AS tok
    UNION ALL SELECT 2, 2, 'y'
    UNION ALL SELECT 4, 1, 'x'
    UNION ALL SELECT 4, 2, 'y'
)

SELECT 'missing' AS problem, * FROM (SELECT id, token_position, tok FROM expected EXCEPT SELECT id, token_position, tok FROM actual)
UNION ALL
SELECT 'unexpected' AS problem, * FROM (SELECT id, token_position, tok FROM actual EXCEPT SELECT id, token_position, tok FROM expected)

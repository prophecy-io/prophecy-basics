-- Test: Regex tokenize splitColumns with saveAllRemainingText
-- Given 3 output columns
-- Expected: 'a,b,c,d' gives a, b, 'cd' and 'x,y' gives x, y, NULL

WITH src AS (
    SELECT 1 AS id, 'a,b,c,d' AS text
    UNION ALL
    SELECT 2 AS id, 'x,y' AS text
),

actual AS (
    {{ prophecy_basics.Regex(['src'], [], '', 'text', '[^,]+', 'tokenize', false, false, '', false, 'splitColumns', 3, 'saveAllRemainingText', 'tok', 'm', false, '_r') }}
),

expected AS (
    SELECT 1 AS id, 'a' AS tok1, 'b' AS tok2, 'cd' AS tok3
    UNION ALL SELECT 2, 'x', 'y', CAST(NULL AS VARCHAR)
)

SELECT 'missing' AS problem, * FROM (SELECT id, tok1, tok2, tok3 FROM expected EXCEPT SELECT id, tok1, tok2, tok3 FROM actual)
UNION ALL
SELECT 'unexpected' AS problem, * FROM (SELECT id, tok1, tok2, tok3 FROM actual EXCEPT SELECT id, tok1, tok2, tok3 FROM expected)

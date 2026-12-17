WITH test_data AS (
    SELECT 1 AS id, 'abc' AS txt
    UNION ALL SELECT 2, 'héllo'
    UNION ALL SELECT 3, 'a\x41b'
    UNION ALL SELECT 4, NULL
),

inplace_result AS (
    {{ prophecy_basics.DataEncoderDecoder('test_data', ['txt'], 'id', 'base64', '', '', '', '', '', '', '', '', '', 'inplace_substitute', '') }}
),

prefix_result AS (
    {{ prophecy_basics.DataEncoderDecoder('test_data', ['txt'], 'id', 'base64', '', '', '', '', '', '', '', '', 'Prefix', 'prefix_suffix_substitute', 'enc_') }}
),

expected AS (
    SELECT 1 AS id, 'YWJj' AS encoded
    UNION ALL SELECT 2, 'aMOpbGxv'
    UNION ALL SELECT 3, 'YVx4NDFi'
    UNION ALL SELECT 4, NULL
)

SELECT 'inplace' AS mode, expected.id, expected.encoded, actual.txt AS actual
FROM expected
JOIN inplace_result AS actual ON actual.id = expected.id
WHERE actual.txt IS DISTINCT FROM expected.encoded
UNION ALL
SELECT 'prefix', expected.id, expected.encoded, actual.enc_txt
FROM expected
JOIN prefix_result AS actual ON actual.id = expected.id
WHERE actual.enc_txt IS DISTINCT FROM expected.encoded

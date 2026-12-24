WITH test_data AS (
    SELECT 1 AS id, 'w6k=' AS b64, 'C3A9' AS hex_value
    UNION ALL SELECT 2, 'YWJj', '616263'
    UNION ALL SELECT 3, NULL, NULL
),

unbase64_result AS (
    {{ prophecy_basics.DataEncoderDecoder('test_data', ['b64'], 'id', 'unbase64', '', '', '', '', '', '', '', '', '', 'inplace_substitute', '') }}
),

unhex_result AS (
    {{ prophecy_basics.DataEncoderDecoder('test_data', ['hex_value'], 'id', 'unhex', '', '', '', '', '', '', '', '', 'Prefix', 'prefix_suffix_substitute', 'dec_') }}
),

expected AS (
    SELECT 1 AS id, 'é' AS decoded
    UNION ALL SELECT 2, 'abc'
    UNION ALL SELECT 3, NULL
)

SELECT 'unbase64' AS method, expected.id, expected.decoded, actual.b64 AS actual
FROM expected
JOIN unbase64_result AS actual ON actual.id = expected.id
WHERE actual.b64 IS DISTINCT FROM expected.decoded
UNION ALL
SELECT 'unhex', expected.id, expected.decoded, actual.dec_hex_value
FROM expected
JOIN unhex_result AS actual ON actual.id = expected.id
WHERE actual.dec_hex_value IS DISTINCT FROM expected.decoded

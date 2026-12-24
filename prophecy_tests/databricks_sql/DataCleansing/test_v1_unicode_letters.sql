-- Test: DataCleansing named form (gem version 2), Letters and Punctuation know the letters of every alphabet:
-- Punctuation keeps accented and non-Latin letters (é, ñ, ß, Привет, Ελλάδα, 東京, 한국) and the accent of a decomposed
-- é, Letters removes them. The original call (no named-form setting) keeps its A-Z behaviour.
{%- set t = target.type -%}
{#- Snowflake stores unquoted names in upper case and the macro quotes the schema's names -#}
{%- set ID = "ID" if t == "snowflake" else "id" -%}
{%- set A = "A" if t == "snowflake" else "a" -%}
{%- set schema = [{"name": ID, "dataType": "int64" if t == "bigquery" else ("number" if t == "snowflake" else "integer")}, {"name": A, "dataType": "string"}] -%}
{#- a combining acute accent (U+0301), written as each warehouse writes a code point -#}
{%- if t in ['snowflake', 'duckdb'] -%}
    {%- set acute = "CHR(769)" -%}
{%- elif t == 'bigquery' -%}
    {%- set acute = "CODE_POINTS_TO_STRING([769])" -%}
{%- else -%}
    {%- set acute = "'\\u0301'" -%}
{%- endif %}

WITH in0 AS (
    SELECT 1 AS id, 'émoji ok' AS a
    UNION ALL SELECT 2 AS id, 'Ünïcödé ñ ß Привет Ελλάδα 東京 한국' AS a
    UNION ALL SELECT 3 AS id, 'Call: 555-1234! a_b €& “q”' AS a
    UNION ALL SELECT 4 AS id, CONCAT('e', {{ acute }}, 'x!') AS a
),

r_punct AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanPunctuations=true, escapeTextValue=true) }}
),
r_punct_keep AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanPunctuations=true, escapeTextValue=true, punctuationToKeep='-') }}
),
r_letters AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanLetters=true, escapeTextValue=true) }}
),
r_letters_keep AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanLetters=true, escapeTextValue=true, lettersToKeep='éÜ') }}
),
r_legacy_punct AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanPunctuations=true) }}
),
r_legacy_letters AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanLetters=true) }}
),

actual AS (
    SELECT 'punct' AS k, id, a FROM r_punct
    UNION ALL SELECT 'punct_keep' AS k, id, a FROM r_punct_keep
    UNION ALL SELECT 'letters' AS k, id, a FROM r_letters
    UNION ALL SELECT 'letters_keep' AS k, id, a FROM r_letters_keep
    UNION ALL SELECT 'legacy_punct' AS k, id, a FROM r_legacy_punct
    UNION ALL SELECT 'legacy_letters' AS k, id, a FROM r_legacy_letters
),

expected AS (
    SELECT 'punct' AS k, 1 AS id, 'émoji ok' AS a
    UNION ALL SELECT 'punct', 2, 'Ünïcödé ñ ß Привет Ελλάδα 東京 한국'
    UNION ALL SELECT 'punct', 3, 'Call 5551234 ab  q'
    UNION ALL SELECT 'punct', 4, CONCAT('e', {{ acute }}, 'x')
    UNION ALL SELECT 'punct_keep', 3, 'Call 555-1234 ab  q'
    UNION ALL SELECT 'letters', 1, ' '
    UNION ALL SELECT 'letters', 2, '      '
    UNION ALL SELECT 'letters', 3, ': 555-1234! _ €& “”'
    UNION ALL SELECT 'letters', 4, CONCAT({{ acute }}, '!')
    UNION ALL SELECT 'letters_keep', 1, 'é '
    UNION ALL SELECT 'letters_keep', 2, 'Üé      '
    UNION ALL SELECT 'legacy_punct', 1, 'moji ok'
    UNION ALL SELECT 'legacy_letters', 1, 'é '
)

-- only the rows the expectations name are compared
SELECT 'DataCleansing v1 unicode letters failed' AS test_name, e.k, e.id, x.a
FROM expected e
LEFT JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.a IS DISTINCT FROM x.a

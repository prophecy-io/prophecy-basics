-- Test: DataCleansing named form (gem version 1), Remove from text: HTML tags, invisible characters (zero-width
-- space, soft hyphen, byte-order mark), and Letters / Numbers / Punctuation with characters to keep, including
-- characters that need escaping in a regex class (] - ^ \) and in a SQL string (').
{%- set t = target.type -%}
{#- Snowflake stores unquoted names in upper case and the macro quotes the schema's names -#}
{%- set ID = "ID" if t == "snowflake" else "id" -%}
{%- set A = "A" if t == "snowflake" else "a" -%}
{%- set schema = [{"name": ID, "dataType": "int64" if t == "bigquery" else ("number" if t == "snowflake" else "integer")}, {"name": A, "dataType": "string"}] -%}
{#- a zero-width space, a soft hyphen and a byte-order mark, written as each warehouse writes a code point -#}
{%- if t in ['snowflake', 'duckdb'] -%}
    {%- set zw = "CHR(8203)" -%}{%- set shy = "CHR(173)" -%}{%- set bom = "CHR(65279)" -%}
{%- elif t == 'bigquery' -%}
    {%- set zw = "CODE_POINTS_TO_STRING([8203])" -%}{%- set shy = "CODE_POINTS_TO_STRING([173])" -%}{%- set bom = "CODE_POINTS_TO_STRING([65279])" -%}
{%- else -%}
    {%- set zw = "'\\u200B'" -%}{%- set shy = "'\\u00AD'" -%}{%- set bom = "'\\uFEFF'" -%}
{%- endif -%}
{%- set q = "'\\''" if t in ['databricks', 'bigquery'] else "''''" %}

WITH in0 AS (
    SELECT 1 AS id, '<b>Bold</b> <i>text</i>' AS a
    UNION ALL SELECT 2 AS id, CONCAT('ab', {{ zw }}, 'c', {{ shy }}, 'd', {{ bom }}) AS a
    UNION ALL SELECT 3 AS id, CONCAT('O', {{ q }}, 'Neil-Smith [x]^ 42\\') AS a
    UNION ALL SELECT 4 AS id, 'a€b,c & d' AS a
),

r_html AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], escapeTextValue=true, removeHtmlTags=true) }}
),
r_invisible AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], escapeTextValue=true, removeInvisibleCharacters=true) }}
),
r_punct_keep AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanPunctuations=true, escapeTextValue=true, punctuationToKeep='\'-]') }}
),
r_punct_non_ascii AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanPunctuations=true, escapeTextValue=true, punctuationToKeep='€&') }}
),
r_letters_keep AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanLetters=true, escapeTextValue=true, lettersToKeep='xS') }}
),
r_numbers_keep AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], cleanNumbers=true, escapeTextValue=true, numbersToKeep='4') }}
),

actual AS (
    SELECT 'html' AS k, id, a FROM r_html
    UNION ALL SELECT 'invisible' AS k, id, a FROM r_invisible
    UNION ALL SELECT 'punct' AS k, id, a FROM r_punct_keep
    UNION ALL SELECT 'punct_non_ascii' AS k, id, a FROM r_punct_non_ascii
    UNION ALL SELECT 'letters' AS k, id, a FROM r_letters_keep
    UNION ALL SELECT 'numbers' AS k, id, a FROM r_numbers_keep
),

expected AS (
    SELECT 'html' AS k, 1 AS id, 'Bold text' AS a
    UNION ALL SELECT 'invisible', 2, 'abcd'
    UNION ALL SELECT 'punct', 3, CONCAT('O', {{ q }}, 'Neil-Smith x] 42')
    UNION ALL SELECT 'punct_non_ascii', 4, 'a€bc & d'
    UNION ALL SELECT 'letters', 1, '<></> <>x</>'
    UNION ALL SELECT 'letters', 3, CONCAT({{ q }}, '-S [x]^ 42\\')
    UNION ALL SELECT 'numbers', 3, CONCAT('O', {{ q }}, 'Neil-Smith [x]^ 4\\')
)

-- only the rows the expectations name are compared
SELECT 'DataCleansing v1 remove from text failed' AS test_name, e.k, e.id, x.a
FROM expected e
LEFT JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.a IS DISTINCT FROM x.a

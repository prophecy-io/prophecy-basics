-- Test: DataCleansing named form (gem version 1), "Spaces at the start and end" with Numbers, Punctuation or Letters:
-- removing characters can leave spaces at the edges ("12 Bob 34" -> " Bob "), so the trim runs after the removals and
-- the result is "Bob". The original positional call keeps its order (trim first), so code written before is unchanged.
{%- set t = target.type -%}
{#- Snowflake stores unquoted names in upper case and the macro quotes the schema's names -#}
{%- set ID = "ID" if t == "snowflake" else "id" -%}
{%- set A = "A" if t == "snowflake" else "a" -%}
{%- set schema = [{"name": ID, "dataType": "int64" if t == "bigquery" else ("number" if t == "snowflake" else "integer")}, {"name": A, "dataType": "string"}] %}

WITH in0 AS (
    SELECT 1 AS id, '12 Bob 34' AS a
    UNION ALL SELECT 2 AS id, '- Amy -' AS a
    UNION ALL SELECT 3 AS id, ' 7 Ann, 8 ' AS a
    UNION ALL SELECT 4 AS id, 'ab 12 cd' AS a
    UNION ALL SELECT 5 AS id, '  Joe  ' AS a
),

r_numbers AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], trimWhiteSpace=true, cleanNumbers=true, escapeTextValue=true) }}
),
r_punct AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], trimWhiteSpace=true, cleanPunctuations=true, escapeTextValue=true) }}
),
r_both AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], trimWhiteSpace=true, cleanNumbers=true, cleanPunctuations=true, escapeTextValue=true) }}
),
r_letters AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], trimWhiteSpace=true, cleanLetters=true, escapeTextValue=true) }}
),
r_numbers_keep AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='keepOriginal', columnNames=[A], trimWhiteSpace=true, cleanNumbers=true, numbersToKeep='3', escapeTextValue=true) }}
),
r_blank_to_null AS (
    {{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=schema, modifyCase='makeUppercase', columnNames=[A], trimWhiteSpace=true, cleanLetters=true, cleanNumbers=true, textEmptyMode='blankToNull', escapeTextValue=true) }}
),
r_original_call AS (
    {{ prophecy_basics.DataCleansing(['in0'], schema, 'keepOriginal', [A], False, 'NA', False, 0, True, False, False, False, False, True) }}
),

actual AS (
    SELECT 'numbers' AS k, id, a FROM r_numbers
    UNION ALL SELECT 'punct' AS k, id, a FROM r_punct
    UNION ALL SELECT 'both' AS k, id, a FROM r_both
    UNION ALL SELECT 'letters' AS k, id, a FROM r_letters
    UNION ALL SELECT 'numbers_keep' AS k, id, a FROM r_numbers_keep
    UNION ALL SELECT 'blank_to_null' AS k, id, a FROM r_blank_to_null
    UNION ALL SELECT 'original' AS k, id, a FROM r_original_call
),

expected AS (
    SELECT 'numbers' AS k, 1 AS id, 'Bob' AS a
    UNION ALL SELECT 'numbers', 3, 'Ann,'
    UNION ALL SELECT 'numbers', 4, 'ab  cd'
    UNION ALL SELECT 'numbers', 5, 'Joe'
    UNION ALL SELECT 'punct', 2, 'Amy'
    UNION ALL SELECT 'punct', 3, '7 Ann 8'
    UNION ALL SELECT 'both', 1, 'Bob'
    UNION ALL SELECT 'both', 2, 'Amy'
    UNION ALL SELECT 'both', 3, 'Ann'
    UNION ALL SELECT 'letters', 4, '12'
    UNION ALL SELECT 'numbers_keep', 1, 'Bob 3'
    UNION ALL SELECT 'blank_to_null', 4, NULL
    UNION ALL SELECT 'original', 1, ' Bob '
    UNION ALL SELECT 'original', 5, 'Joe'
)

-- only the rows the expectations name are compared
SELECT 'DataCleansing v1 trim after removals failed' AS test_name, e.k, e.id, x.a
FROM expected e
LEFT JOIN actual x ON e.k = x.k AND e.id = x.id
WHERE e.a IS DISTINCT FROM x.a

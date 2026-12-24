-- Test: DataCleansing named form, "Remove rows / columns that are entirely NULL" with Blank to NULL or 0 to NULL on. The
-- check runs on the input and again on the cleaned values, so a row or a column that cleaning made NULL goes too:
--   sample_*, rows_only, columns_only: a row and a column of blanks; "New input columns" off and on; each switch alone
--   blank_leave, spaces_no_trim:       a value of only spaces is NULL only when trimmed
--   blank_fill_0:                      ('', NULL) with NULL to 0 stays as (NULL, 0); (NULL, NULL) goes, by the input
--   fill_fill:                         neither option on: only the check on the input
--   unselected_*:                      a column that is not cleaned counts with its input value
--   filled_column_gone:                amount is NULL in the input, so it goes although NULL to 0 would fill it
--   *_column_row_stays:                a column that cleaning made NULL goes, but its input values still count for the
--                                      check on the input: ('', NULL) is not an empty row, so it stays as 0
--   every_column_kept:                 when every column would go, none does
-- Each output row is compared as JSON, which shows the columns that are left. The inputs are views, read when the model
-- runs as the gem's split input is.
{%- set sources = {
    'sample': {
        'schema': [{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}, {"name": "all_null", "dataType": "String"}, {"name": "all_blank", "dataType": "String"}, {"name": "amt", "dataType": "Integer"}],
        'sql': "SELECT CAST(1 AS INT64) AS id, CAST('  ann lee ' AS STRING) AS name, CAST(NULL AS STRING) AS all_null, CAST('' AS STRING) AS all_blank, CAST(NULL AS INT64) AS amt
                UNION ALL SELECT CAST(NULL AS INT64), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS INT64)
                UNION ALL SELECT CAST(NULL AS INT64), CAST('' AS STRING), CAST(NULL AS STRING), CAST('' AS STRING), CAST(NULL AS INT64)
                UNION ALL SELECT CAST(4 AS INT64), CAST('bob' AS STRING), CAST(NULL AS STRING), CAST('' AS STRING), CAST(5 AS INT64)"},
    'pairs': {
        'schema': [{"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}],
        'sql': "SELECT CAST('x' AS STRING) AS name, CAST(1 AS INT64) AS amount
                UNION ALL SELECT CAST('' AS STRING), CAST(NULL AS INT64)
                UNION ALL SELECT CAST(NULL AS STRING), CAST(NULL AS INT64)
                UNION ALL SELECT CAST('  ' AS STRING), CAST(NULL AS INT64)"},
    'zeros': {
        'schema': [{"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}, {"name": "zeros", "dataType": "Integer"}],
        'sql': "SELECT CAST('a' AS STRING) AS name, CAST(5 AS INT64) AS amount, CAST(0 AS INT64) AS zeros
                UNION ALL SELECT CAST('u' AS STRING), CAST(0 AS INT64), CAST(0 AS INT64)
                UNION ALL SELECT CAST(NULL AS STRING), CAST(0 AS INT64), CAST(0 AS INT64)
                UNION ALL SELECT CAST(NULL AS STRING), CAST(NULL AS INT64), CAST(NULL AS INT64)"},
    'fill': {
        'schema': [{"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}],
        'sql': "SELECT CAST('x' AS STRING) AS name, CAST(NULL AS INT64) AS amount
                UNION ALL SELECT CAST('' AS STRING), CAST(NULL AS INT64)"},
    'blank_col': {
        'schema': [{"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}],
        'sql': "SELECT CAST('' AS STRING) AS name, CAST(NULL AS INT64) AS amount
                UNION ALL SELECT CAST('' AS STRING), CAST(5 AS INT64)"},
    'zero_col': {
        'schema': [{"name": "name", "dataType": "String"}, {"name": "amount", "dataType": "Integer"}],
        'sql': "SELECT CAST(NULL AS STRING) AS name, CAST(0 AS INT64) AS amount
                UNION ALL SELECT CAST('a' AS STRING), CAST(NULL AS INT64)"},
    'blank': {
        'schema': [{"name": "a", "dataType": "String"}, {"name": "b", "dataType": "String"}],
        'sql': "SELECT CAST('' AS STRING) AS a, CAST(NULL AS STRING) AS b
                UNION ALL SELECT CAST('' AS STRING), CAST(NULL AS STRING)"},
} -%}
{%- set relations = {} -%}
{%- for name, source in sources.items() -%}
    {%- do relations.update({name: api.Relation.create(database=target.database, schema=target.schema, identifier='dc_test_null_after_' ~ name ~ '_src')}) -%}
    {%- if execute -%}
        {%- do run_query("CREATE OR REPLACE VIEW " ~ relations[name] ~ " AS " ~ source.sql) -%}
    {%- endif -%}
{%- endfor -%}
{#- case, source, cleaned columns (none: every column, "New input columns" on), text mode, number mode, trim,
    remove rows, remove columns, columns left, rows left -#}
{%- set cases = [
    ['sample_listed', 'sample', ['id', 'name', 'all_null', 'all_blank', 'amt'], 'blankToNull', 'leave', true, true, true,
     ['id', 'name', 'amt'], [[1, 'ann lee', none], [4, 'bob', 5]]],
    ['sample_every', 'sample', none, 'blankToNull', 'leave', true, true, true,
     ['id', 'name', 'amt'], [[1, 'ann lee', none], [4, 'bob', 5]]],
    ['rows_only', 'sample', ['id', 'name', 'all_null', 'all_blank', 'amt'], 'blankToNull', 'leave', true, true, false,
     ['id', 'name', 'all_null', 'all_blank', 'amt'], [[1, 'ann lee', none, none, none], [4, 'bob', none, none, 5]]],
    ['columns_only', 'sample', ['id', 'name', 'all_null', 'all_blank', 'amt'], 'blankToNull', 'leave', true, false, true,
     ['id', 'name', 'amt'], [[1, 'ann lee', none], [none, none, none], [none, none, none], [4, 'bob', 5]]],
    ['blank_leave', 'pairs', ['name', 'amount'], 'blankToNull', 'leave', true, true, true,
     ['name', 'amount'], [['x', 1]]],
    ['spaces_no_trim', 'pairs', ['name', 'amount'], 'blankToNull', 'leave', false, true, true,
     ['name', 'amount'], [['x', 1], ['  ', none]]],
    ['blank_fill_0', 'pairs', ['name', 'amount'], 'blankToNull', 'nullToZero', true, true, true,
     ['name', 'amount'], [['x', 1], [none, 0], [none, 0]]],
    ['fill_fill', 'pairs', ['name', 'amount'], 'nullToBlank', 'nullToZero', true, true, true,
     ['name', 'amount'], [['x', 1], ['', 0], ['', 0]]],
    ['unselected_text', 'pairs', ['amount'], 'blankToNull', 'zeroToNull', true, true, true,
     ['name', 'amount'], [['x', 1], ['', none], ['  ', none]]],
    ['zero_to_null', 'zeros', none, 'leave', 'zeroToNull', true, true, true,
     ['name', 'amount'], [['a', 5], ['u', none]]],
    ['unselected_value', 'zeros', ['amount', 'zeros'], 'leave', 'zeroToNull', true, true, true,
     ['name', 'amount'], [['a', 5], ['u', none]]],
    ['filled_column_gone', 'fill', ['name', 'amount'], 'blankToNull', 'nullToZero', true, true, true,
     ['name'], [['x']]],
    ['blank_column_row_stays', 'blank_col', none, 'blankToNull', 'nullToZero', true, true, true,
     ['amount'], [[0], [5]]],
    ['zero_column_row_stays', 'zero_col', ['name', 'amount'], 'nullToBlank', 'zeroToNull', true, true, true,
     ['name'], [[''], ['a']]],
    ['every_column_kept', 'blank', ['a', 'b'], 'blankToNull', 'leave', true, false, true,
     ['a', 'b'], [[none, none], [none, none]]],
] %}

WITH
{%- for c in cases %}
r_{{ c[0] }} AS (
    {{ prophecy_basics.DataCleansing(relation_name=[relations[c[1]]], schema=sources[c[1]].schema, modifyCase='keepOriginal', columnNames=c[2] or [], excludedColumns=(none if c[2] else []), textEmptyMode=c[3], numberEmptyMode=c[4], trimWhiteSpace=c[5], removeRowNullAllCols=c[6], removeColumnNullAllRows=c[7], escapeTextValue=true, input_relations=[relations[c[1]]]) }}
),
{%- endfor %}

actual AS (
    SELECT k, j, COUNT(*) AS n FROM (
{%- for c in cases %}
        {% if not loop.first %}UNION ALL {% endif %}SELECT '{{ c[0] }}' AS k, TO_JSON_STRING(r) AS j FROM r_{{ c[0] }} r
{%- endfor %}
    ) a GROUP BY k, j
),

expected AS (
    SELECT k, j, COUNT(*) AS n FROM (
{%- for c in cases %}
    {%- set outer = loop -%}
    {%- set cols = c[8] -%}
    {%- for row in c[9] %}
        {%- set fields = [] -%}
        {%- for name in cols -%}
            {%- do fields.append(tojson(name) ~ ':' ~ tojson(row[cols.index(name)])) -%}
        {%- endfor %}
        {% if not (outer.first and loop.first) %}UNION ALL {% endif %}SELECT '{{ c[0] }}' AS k, '{{ '{' ~ fields | join(',') ~ '}' }}' AS j
    {%- endfor %}
{%- endfor %}
    ) e GROUP BY k, j
)

SELECT 'DataCleansing remove NULL after cleaning failed' AS test_name, COALESCE(e.k, x.k) AS k, e.j AS expected_row,
       x.j AS actual_row, e.n AS expected_n, x.n AS actual_n
FROM expected e
FULL OUTER JOIN actual x ON e.k = x.k AND e.j = x.j
WHERE e.n IS NULL OR x.n IS NULL OR e.n <> x.n

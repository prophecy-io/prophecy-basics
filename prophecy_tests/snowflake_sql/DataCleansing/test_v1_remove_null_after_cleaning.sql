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
        'schema': [{"name": "ID", "dataType": "Number"}, {"name": "NAME", "dataType": "String"}, {"name": "ALL_NULL", "dataType": "String"}, {"name": "ALL_BLANK", "dataType": "String"}, {"name": "AMT", "dataType": "Number"}],
        'sql': "SELECT 1::NUMBER(10, 0) AS ID, '  ann lee '::VARCHAR AS NAME, NULL::VARCHAR AS ALL_NULL, ''::VARCHAR AS ALL_BLANK, NULL::NUMBER(10, 0) AS AMT
                UNION ALL SELECT NULL::NUMBER(10, 0), NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::NUMBER(10, 0)
                UNION ALL SELECT NULL::NUMBER(10, 0), ''::VARCHAR, NULL::VARCHAR, ''::VARCHAR, NULL::NUMBER(10, 0)
                UNION ALL SELECT 4::NUMBER(10, 0), 'bob'::VARCHAR, NULL::VARCHAR, ''::VARCHAR, 5::NUMBER(10, 0)"},
    'pairs': {
        'schema': [{"name": "NAME", "dataType": "String"}, {"name": "AMOUNT", "dataType": "Number"}],
        'sql': "SELECT 'x'::VARCHAR AS NAME, 1::NUMBER(10, 0) AS AMOUNT
                UNION ALL SELECT ''::VARCHAR, NULL::NUMBER(10, 0)
                UNION ALL SELECT NULL::VARCHAR, NULL::NUMBER(10, 0)
                UNION ALL SELECT '  '::VARCHAR, NULL::NUMBER(10, 0)"},
    'zeros': {
        'schema': [{"name": "NAME", "dataType": "String"}, {"name": "AMOUNT", "dataType": "Number"}, {"name": "ZEROS", "dataType": "Number"}],
        'sql': "SELECT 'a'::VARCHAR AS NAME, 5::NUMBER(10, 0) AS AMOUNT, 0::NUMBER(10, 0) AS ZEROS
                UNION ALL SELECT 'u'::VARCHAR, 0::NUMBER(10, 0), 0::NUMBER(10, 0)
                UNION ALL SELECT NULL::VARCHAR, 0::NUMBER(10, 0), 0::NUMBER(10, 0)
                UNION ALL SELECT NULL::VARCHAR, NULL::NUMBER(10, 0), NULL::NUMBER(10, 0)"},
    'fill': {
        'schema': [{"name": "NAME", "dataType": "String"}, {"name": "AMOUNT", "dataType": "Number"}],
        'sql': "SELECT 'x'::VARCHAR AS NAME, NULL::NUMBER(10, 0) AS AMOUNT
                UNION ALL SELECT ''::VARCHAR, NULL::NUMBER(10, 0)"},
    'blank_col': {
        'schema': [{"name": "NAME", "dataType": "String"}, {"name": "AMOUNT", "dataType": "Number"}],
        'sql': "SELECT ''::VARCHAR AS NAME, NULL::NUMBER(10, 0) AS AMOUNT
                UNION ALL SELECT ''::VARCHAR, 5::NUMBER(10, 0)"},
    'zero_col': {
        'schema': [{"name": "NAME", "dataType": "String"}, {"name": "AMOUNT", "dataType": "Number"}],
        'sql': "SELECT NULL::VARCHAR AS NAME, 0::NUMBER(10, 0) AS AMOUNT
                UNION ALL SELECT 'a'::VARCHAR, NULL::NUMBER(10, 0)"},
    'blank': {
        'schema': [{"name": "A", "dataType": "String"}, {"name": "B", "dataType": "String"}],
        'sql': "SELECT ''::VARCHAR AS A, NULL::VARCHAR AS B
                UNION ALL SELECT ''::VARCHAR, NULL::VARCHAR"},
} -%}
{%- set relations = {} -%}
{%- for name, source in sources.items() -%}
    {%- do relations.update({name: api.Relation.create(database=target.database, schema=target.schema, identifier='DC_TEST_NULL_AFTER_' ~ name | upper ~ '_SRC')}) -%}
    {%- if execute -%}
        {%- do run_query("CREATE OR REPLACE VIEW " ~ relations[name] ~ " AS " ~ source.sql) -%}
    {%- endif -%}
{%- endfor -%}
{#- case, source, cleaned columns (none: every column, "New input columns" on), text mode, number mode, trim,
    remove rows, remove columns, columns left, rows left -#}
{%- set cases = [
    ['sample_listed', 'sample', ['ID', 'NAME', 'ALL_NULL', 'ALL_BLANK', 'AMT'], 'blankToNull', 'leave', true, true, true,
     ['ID', 'NAME', 'AMT'], [[1, 'ann lee', none], [4, 'bob', 5]]],
    ['sample_every', 'sample', none, 'blankToNull', 'leave', true, true, true,
     ['ID', 'NAME', 'AMT'], [[1, 'ann lee', none], [4, 'bob', 5]]],
    ['rows_only', 'sample', ['ID', 'NAME', 'ALL_NULL', 'ALL_BLANK', 'AMT'], 'blankToNull', 'leave', true, true, false,
     ['ID', 'NAME', 'ALL_NULL', 'ALL_BLANK', 'AMT'], [[1, 'ann lee', none, none, none], [4, 'bob', none, none, 5]]],
    ['columns_only', 'sample', ['ID', 'NAME', 'ALL_NULL', 'ALL_BLANK', 'AMT'], 'blankToNull', 'leave', true, false, true,
     ['ID', 'NAME', 'AMT'], [[1, 'ann lee', none], [none, none, none], [none, none, none], [4, 'bob', 5]]],
    ['blank_leave', 'pairs', ['NAME', 'AMOUNT'], 'blankToNull', 'leave', true, true, true,
     ['NAME', 'AMOUNT'], [['x', 1]]],
    ['spaces_no_trim', 'pairs', ['NAME', 'AMOUNT'], 'blankToNull', 'leave', false, true, true,
     ['NAME', 'AMOUNT'], [['x', 1], ['  ', none]]],
    ['blank_fill_0', 'pairs', ['NAME', 'AMOUNT'], 'blankToNull', 'nullToZero', true, true, true,
     ['NAME', 'AMOUNT'], [['x', 1], [none, 0], [none, 0]]],
    ['fill_fill', 'pairs', ['NAME', 'AMOUNT'], 'nullToBlank', 'nullToZero', true, true, true,
     ['NAME', 'AMOUNT'], [['x', 1], ['', 0], ['', 0]]],
    ['unselected_text', 'pairs', ['AMOUNT'], 'blankToNull', 'zeroToNull', true, true, true,
     ['NAME', 'AMOUNT'], [['x', 1], ['', none], ['  ', none]]],
    ['zero_to_null', 'zeros', none, 'leave', 'zeroToNull', true, true, true,
     ['NAME', 'AMOUNT'], [['a', 5], ['u', none]]],
    ['unselected_value', 'zeros', ['AMOUNT', 'ZEROS'], 'leave', 'zeroToNull', true, true, true,
     ['NAME', 'AMOUNT'], [['a', 5], ['u', none]]],
    ['filled_column_gone', 'fill', ['NAME', 'AMOUNT'], 'blankToNull', 'nullToZero', true, true, true,
     ['NAME'], [['x']]],
    ['blank_column_row_stays', 'blank_col', none, 'blankToNull', 'nullToZero', true, true, true,
     ['AMOUNT'], [[0], [5]]],
    ['zero_column_row_stays', 'zero_col', ['NAME', 'AMOUNT'], 'nullToBlank', 'zeroToNull', true, true, true,
     ['NAME'], [[''], ['a']]],
    ['every_column_kept', 'blank', ['A', 'B'], 'blankToNull', 'leave', true, false, true,
     ['A', 'B'], [[none, none], [none, none]]],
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
        {% if not loop.first %}UNION ALL {% endif %}SELECT '{{ c[0] }}' AS k, TO_JSON(OBJECT_CONSTRUCT_KEEP_NULL(*)) AS j FROM r_{{ c[0] }}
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
        {%- for name in cols | sort -%}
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

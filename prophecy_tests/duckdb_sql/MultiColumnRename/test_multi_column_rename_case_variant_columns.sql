-- Given columns "a", "A" and "B" with only a selected, when prefix x_ is added, then the select list is "a" AS "x_a", "A", "B" (DuckDB resolves "A" to "a", so the generated SQL is compared instead of the data)

{% set rendered_sql = prophecy_basics.MultiColumnRename('test_data', ['a'], 'editPrefixSuffix', ['a', 'A', 'B'], 'Prefix', 'x_') %}
{% set compact_sql = rendered_sql | replace(' ', '') | replace('\n', '') %}

SELECT
    'MultiColumnRename case variant columns test failed' AS test_name,
    '{{ compact_sql }}' AS actual_sql
WHERE '{{ compact_sql }}' != 'select"a"AS"x_a","A","B"fromtest_data'

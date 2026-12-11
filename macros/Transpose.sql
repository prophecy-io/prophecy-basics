{#
  Transpose Macro Gem
  ===================

  Turns wide data into long data: each chosen measure column becomes its own row
  with a name column (which field it was) and a value column (the cell contents),
  while key columns are repeated on every row.

  Parameters:
    - relation_name (list): Source relation(s).
    - keyColumns (list): Identifier columns repeated in each union branch.
    - dataColumns (list): Columns to unpivot; each becomes a row with literal name + CAST value AS STRING.
    - nameColumn, valueColumn: Output column names for the unpivoted pair.
    - schema: Input column names, filled in by the gem; unused in default__.
    - customNames: true when nameColumn/valueColumn are not 'Name'/'Value'; the gem's form reads it, default__ ignores it.

  Adapter Support:
    - default__ (backticks, CAST AS STRING), snowflake__, duckdb__ (CAST AS VARCHAR)
    - snowflake__ upper-cases nameColumn/valueColumn when they are plain identifiers (e.g. Name -> "NAME")

  Depends on schema parameter:
    No

  Macro Call Examples (default__):
    {{ prophecy_basics.Transpose(['t'], ['id'], ['q1','q2'], 'metric', 'amount', [], true) }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.Transpose(['t'], ['id'], ['q1','q2'], 'metric', 'amount', [], true) }}

    Resolved query (default__):
      SELECT `id`, 'q1' AS `metric`, CAST(`q1` AS STRING) AS `amount` FROM t
      UNION ALL
      SELECT `id`, 'q2' AS `metric`, CAST(`q2` AS STRING) AS `amount` FROM t
#}
{% macro Transpose(relation_name,
        keyColumns,
        dataColumns,
        nameColumn,
        valueColumn,
        schema=[],
        customNames=false) -%}
    {{ return(adapter.dispatch('Transpose', 'prophecy_basics')(relation_name,
        keyColumns,
        dataColumns,
        nameColumn,
        valueColumn,
        schema,
        customNames)) }}
{% endmacro %}


{%- macro default__Transpose(
        relation_name,
        keyColumns,
        dataColumns,
        nameColumn,
        valueColumn,
        schema=[],
        customNames=false
) -%}

    {% set bt = "`" %}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {%- if dataColumns and (nameColumn | length > 0) and (valueColumn | length > 0) -%}

        {%- set union_queries = [] -%}

        {%- for data_col in dataColumns -%}
            {%- set select_list = [] -%}

            {# key columns (if any) #}
            {%- if keyColumns -%}
                {%- for key in keyColumns -%}
                    {%- do select_list.append(bt ~ key ~ bt) %}
                {%- endfor -%}
            {%- endif -%}

            {# literal column name → nameColumn alias (escape single quotes in column names) #}
            {%- do select_list.append("'" ~ (data_col | replace("\\", "\\\\") | replace("'", "''")) ~ "' AS " ~ bt ~ nameColumn ~ bt) -%}

            {# actual value → valueColumn alias #}
            {%- do select_list.append(
                    'CAST(' ~ bt ~ data_col ~ bt ~ ' AS STRING) AS ' ~ bt ~ valueColumn ~ bt
                ) -%}

            {%- set query = 'SELECT ' ~ (select_list | join(', ')) ~
                            ' FROM ' ~ (relation_list | join(', ')) -%}
            {%- do union_queries.append(query) -%}
        {%- endfor -%}

        {{ union_queries | join('\nUNION ALL\n') }}

    {%- else -%}
        SELECT * FROM {{ relation_list | join(', ') }}
    {%- endif -%}

{%- endmacro -%}

{%- macro snowflake__Transpose(
        relation_name,
        keyColumns,
        dataColumns,
        nameColumn,
        valueColumn,
        schema=[],
        customNames=false
) -%}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- if dataColumns and (nameColumn | length > 0) and (valueColumn | length > 0) -%}

        {# Snowflake resolves unquoted identifiers to upper case, so plain output names
           (e.g. the default Name/Value) are upper-cased to stay consistent with the
           inferred schema used by downstream gems; names needing quotes keep their case #}
        {%- set name_col = nameColumn | upper if modules.re.match('^[A-Za-z_][A-Za-z0-9_$]*$', nameColumn) else nameColumn -%}
        {%- set value_col = valueColumn | upper if modules.re.match('^[A-Za-z_][A-Za-z0-9_$]*$', valueColumn) else valueColumn -%}

        {%- set union_queries = [] -%}

        {%- for data_col in dataColumns -%}
            {%- set select_list = [] -%}

            {# key columns (if any) #}
            {%- if keyColumns -%}
                {%- for key in keyColumns -%}
                    {%- do select_list.append(prophecy_basics.quote_identifier(key)) %}
                {%- endfor -%}
            {%- endif -%}

            {# literal column name → nameColumn alias #}
            {%- do select_list.append("'" ~ data_col ~ "' AS " ~ prophecy_basics.quote_identifier(name_col)) -%}

            {# actual value → valueColumn alias #}
            {%- do select_list.append(
                    'CAST(' ~ prophecy_basics.quote_identifier(data_col) ~ ' AS VARCHAR) AS ' ~ prophecy_basics.quote_identifier(value_col)
                ) -%}

            {%- set query = 'SELECT ' ~ (select_list | join(', ')) ~
                            ' FROM ' ~ (relation_list | join(', ')) -%}
            {%- do union_queries.append(query) -%}
        {%- endfor -%}

        {{ union_queries | join('\nUNION ALL\n') }}

    {%- else -%}
        SELECT * FROM {{ relation_list | join(', ') }}
    {%- endif -%}

{%- endmacro -%}

{%- macro duckdb__Transpose(
        relation_name,
        keyColumns,
        dataColumns,
        nameColumn,
        valueColumn,
        schema=[],
        customNames=false
) -%}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- if dataColumns and (nameColumn | length > 0) and (valueColumn | length > 0) -%}

        {%- set union_queries = [] -%}

        {%- for data_col in dataColumns -%}
            {%- set select_list = [] -%}

            {# key columns (if any) #}
            {%- if keyColumns -%}
                {%- for key in keyColumns -%}
                    {%- do select_list.append(prophecy_basics.quote_identifier(key)) %}
                {%- endfor -%}
            {%- endif -%}

            {# literal column name → nameColumn alias #}
            {%- do select_list.append("'" ~ data_col ~ "' AS " ~ prophecy_basics.quote_identifier(nameColumn)) -%}

            {# actual value → valueColumn alias #}
            {%- do select_list.append(
                    'CAST(' ~ prophecy_basics.quote_identifier(data_col) ~ ' AS VARCHAR) AS ' ~ prophecy_basics.quote_identifier(valueColumn)
                ) -%}

            {%- set query = 'SELECT ' ~ (select_list | join(', ')) ~
                            ' FROM ' ~ (relation_list | join(', ')) -%}
            {%- do union_queries.append(query) -%}
        {%- endfor -%}

        {{ union_queries | join('\nUNION ALL\n') }}

    {%- else -%}
        SELECT * FROM {{ relation_list | join(', ') }}
    {%- endif -%}

{%- endmacro -%}
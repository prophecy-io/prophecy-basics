{% macro evaluate_expression(expression, column='') -%}
    {{ return(adapter.dispatch('evaluate_expression', 'prophecy_basics')(expression, column)) }}
{%- endmacro %}

{% macro default__evaluate_expression(expression, column='') %}
{#
  Evaluate a SQL expression and return the result for Databricks.
  
  Args:
    expression: SQL expression to evaluate
    column: Fallback value (optional, for compile-time compatibility)
  
  Returns:
    String result of the expression evaluation
#}
{% if execute %}
  {% set sql_query = 'SELECT ' ~ expression ~ ' AS result' %}
  {% set result = run_query(sql_query) %}
  {% if result and result.rows %}
    {{ result.rows[0][0] }}
  {% else %}
    {{ column if column else 'false' }}
  {% endif %}
{% else %}
  {# Fallback for compile time #}
  {{ column if column else 'false' }}
{% endif %}
{% endmacro %}

{% macro duckdb__evaluate_expression(expression, column='') %}
{#
  Evaluate a SQL expression and return the result for DuckDB.
  
  Args:
    expression: SQL expression to evaluate
    column: Fallback value (optional, for compile-time compatibility)
  
  Returns:
    String result of the expression evaluation
#}
{% if execute %}
  {% set sql_query = 'SELECT ' ~ expression ~ ' AS result' %}
  {% set result = run_query(sql_query) %}
  {% if result and result.rows %}
    {{ result.rows[0][0] }}
  {% else %}
    {{ column if column else 'false' }}
  {% endif %}
{% else %}
  {# Fallback for compile time #}
  {{ column if column else 'false' }}
{% endif %}
{% endmacro %}

{% macro evaluate_expressions(expressions, fallbacks) %}
{#
  Evaluate many SQL expressions and return their results as a list of strings, in order.

  Each result is what evaluate_expression gives for that expression, trimmed. Up to 500
  expressions share one query: with one query each, a gem that evaluates an expression per
  column spends minutes compiling a wide table.

  Args:
    expressions: SQL expressions to evaluate
    fallbacks: One value per expression, used while dbt parses or when a query returns no rows

  Returns:
    List of strings, one per expression
#}
{%- set results = [] -%}
{%- if execute -%}
  {%- set batch_size = 500 -%}
  {%- for start in range(0, expressions | length, batch_size) -%}
    {%- set batch = expressions[start:start + batch_size] -%}
    {%- set select_items = [] -%}
    {%- for expression in batch -%}
      {#- The line break keeps the alias when the expression ends with a -- comment -#}
      {%- do select_items.append(expression ~ '\n AS result_' ~ loop.index0) -%}
    {%- endfor -%}
    {%- set result = run_query('SELECT ' ~ select_items | join(',\n ')) -%}
    {%- for expression in batch -%}
      {%- set value -%}
        {%- if result and result.rows -%}
          {{ result.rows[0][loop.index0] }}
        {%- else -%}
          {{ fallbacks[start + loop.index0] }}
        {%- endif -%}
      {%- endset -%}
      {%- do results.append(value | trim) -%}
    {%- endfor -%}
  {%- endfor -%}
{%- else -%}
  {%- for fallback in fallbacks -%}
    {%- do results.append(fallback | trim) -%}
  {%- endfor -%}
{%- endif -%}
{{ return(results) }}
{% endmacro %}

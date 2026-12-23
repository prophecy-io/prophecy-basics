{#
  ToDo Macro Gem
  ==============

  Marks unfinished work in a model: when this runs, the query stops with a clear
  message so you do not silently ship placeholder logic to production.

  Parameters:
    - diag_message (string): Message embedded in the raised error. It is written as one
      string literal for the adapter (prophecy_basics.sql_string_literal), so quotes and
      backslashes are kept as typed; line breaks become spaces.
    - relation_name (list, optional): The gem's input relations. Unused by the SQL; it is how
      the SQL Editor knows the gem's inputs, so they survive a code -> visual cycle.

  Adapter Support:
    - default__ (raise_error), duckdb__ (error), bigquery__ (ERROR), snowflake__ (invalid cast)

  Depends on schema parameter:
    No

  Macro Call Examples:
    {{ prophecy_basics.ToDo('Replace this model with real logic') }}
    {{ prophecy_basics.ToDo("Component type: Report Text is not supported.", ['AlteryxSelect_28']) }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.ToDo('Replace this model with real logic') }}

    Resolved query (default__):
      SELECT *
      FROM (
          SELECT cast(1 as string) as error_message
      ) AS dummy
      WHERE raise_error('ToDo: Replace this model with real logic') IS NULL
#}
{% macro ToDo(diag_message, relation_name=[]) -%}
    {{ return(adapter.dispatch('ToDo', 'prophecy_basics')(diag_message)) }}
{% endmacro %}


{% macro default__ToDo(diag_message) %}
    SELECT *
    FROM (
        SELECT cast(1 as string) as error_message
    ) AS dummy
    WHERE raise_error({{ prophecy_basics.sql_string_literal('ToDo: ' ~ diag_message) }}) IS NULL
{% endmacro %}

{% macro duckdb__ToDo(diag_message) %}
    SELECT *
    FROM (
        SELECT CAST(1 AS VARCHAR) AS error_message
    ) AS dummy
    WHERE error({{ prophecy_basics.sql_string_literal('ToDo: ' ~ diag_message) }}) IS NULL
{% endmacro %}

{% macro bigquery__ToDo(diag_message) %}
    SELECT ERROR({{ prophecy_basics.sql_string_literal('ToDo: ' ~ diag_message) }})
{% endmacro %}

{% macro snowflake__ToDo(diag_message) %}
    SELECT CAST({{ prophecy_basics.sql_string_literal('ToDo: ' ~ diag_message) }} AS INT) AS error_message
{% endmacro %}
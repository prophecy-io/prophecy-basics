{#
  WeightedAverage Macro Gem
  =========================

  Computes a weighted average: each value is multiplied by its weight, summed,
  and divided by the sum of weights—overall or separately for each group you name.

  Parameters:
    - relation_name (list): Source relation(s).
    - valueFieldColumn, weightFieldColumn: Numeric column names.
    - outputFieldName: Alias for the weighted average expression.
    - groupByColumnNames (list): Empty → single aggregate row; else GROUP BY these columns.

  Adapter Support:
    - default__ (one implementation used by all adapters; identifier quoting dispatches per adapter)

  Depends on schema parameter:
    No

  Macro Call Examples (default__):
    {{ prophecy_basics.WeightedAverage(['t'], 'score', 'w', 'wavg', []) }}
    {{ prophecy_basics.WeightedAverage(['t'], 'amt', 'qty', 'wa', ['region']) }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.WeightedAverage(['t'], 'score', 'w', 'wavg', []) }}

    Resolved query (default__):
      select
          sum(`score` * `w`) / nullif(sum(`w`), 0) as `wavg`
      from t
#}
{% macro WeightedAverage(relation_name,
        valueFieldColumn,
        weightFieldColumn,
        outputFieldName,
        groupByColumnNames) -%}
    {{ return(adapter.dispatch('WeightedAverage', 'prophecy_basics')(relation_name,
        valueFieldColumn,
        weightFieldColumn,
        outputFieldName,
        groupByColumnNames)) }}
{% endmacro %}


{%- macro default__WeightedAverage(
        relation_name,
        valueFieldColumn,
        weightFieldColumn,
        outputFieldName,
        groupByColumnNames
) -%}

{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{%- set quoted_value = prophecy_basics.quote_identifier(valueFieldColumn) -%}
{%- set quoted_weight = prophecy_basics.quote_identifier(weightFieldColumn) -%}
{%- set quoted_output = prophecy_basics.quote_identifier(outputFieldName) -%}
{%- set weighted_avg_expr = "sum(" ~ quoted_value ~ " * " ~ quoted_weight ~ ") / nullif(sum(" ~ quoted_weight ~ "), 0) as " ~ quoted_output -%}
{%- set quoted_group_columns = [] -%}
{%- for column in groupByColumnNames -%}
    {%- do quoted_group_columns.append(prophecy_basics.quote_identifier(column)) -%}
{%- endfor -%}

{%- if quoted_group_columns -%}
select
    {{ quoted_group_columns | join(', ') }},
    {{ weighted_avg_expr }}
from {{ relation_list | join(', ') }}
group by {{ quoted_group_columns | join(', ') }}
{%- else -%}
select
    {{ weighted_avg_expr }}
from {{ relation_list | join(', ') }}
{%- endif -%}

{%- endmacro -%}

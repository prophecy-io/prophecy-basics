{% materialization truncate_insert, default %}

  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set existing_relation = load_relation(this) -%}
  {%- set full_refresh_mode = should_full_refresh() -%}
  {%- set grant_config = config.get('grants') -%}
  {%- set insert_by = prophecy_basics.truncate_insert_by(config.get('truncate_insert_by', 'name')) -%}

  {%- set truncate_mode = existing_relation is not none
                          and existing_relation.is_table
                          and not full_refresh_mode -%}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if truncate_mode %}

    {#- Before the truncate, so that a table the model no longer fits keeps its rows. -#}
    {%- set insert_columns = prophecy_basics.truncate_insert_columns(existing_relation, sql, insert_by) -%}

    {%- do prophecy_basics.prophecy_truncate_relation(existing_relation) -%}

    {% call statement('main') -%}
      insert into {{ target_relation }} ({{ insert_columns | join(', ') }})
      {{ sql }}
    {%- endcall %}

  {% else %}

    {% if existing_relation is not none %}
      {%- do adapter.drop_relation(existing_relation) -%}
    {% endif %}

    {% call statement('main') -%}
      {{ create_table_as(False, target_relation, sql) }}
    {%- endcall %}

  {% endif %}

  {%- do persist_docs(target_relation, model) -%}

  {%- set should_revoke = should_revoke(existing_relation, full_refresh_mode=not truncate_mode) -%}
  {%- do apply_grants(target_relation, grant_config, should_revoke=should_revoke) -%}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {%- do adapter.commit() -%}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}


{#- The model config `truncate_insert_by`: 'name' (default), or 'position' for a model whose columns have other names
    than the table's on purpose. -#}
{% macro truncate_insert_by(value) %}
  {%- set insert_by = value | string | trim | lower -%}
  {%- if insert_by not in ['name', 'position'] -%}
    {%- do exceptions.raise_compiler_error(
      "The config truncate_insert_by is '" ~ value ~ "'. Use 'name' (the default) or 'position'."
    ) -%}
  {%- endif -%}
  {{ return(insert_by) }}
{% endmacro %}


{#- The table's columns the model's values go to, quoted, in the order the model returns them.
    Without this list the warehouse fills the table by position, and values land in the wrong columns once the
    model's columns are renamed, moved, or added and removed. A model and a table with different columns are
    refused: a value with no column would be lost, and a column with no value would be emptied.
    By position it is the table's own columns, and only their number has to match. -#}
{% macro truncate_insert_columns(relation, sql, insert_by='name') %}
  {%- set table_columns = adapter.get_columns_in_relation(relation) | map(attribute='name') | list -%}
  {%- set model_columns = get_columns_in_query(sql) | list -%}

  {%- if insert_by == 'position' and model_columns | length != table_columns | length -%}
    {%- do exceptions.raise_compiler_error(
      'Truncate and insert into ' ~ relation ~ ' by position stopped, because the model returns '
      ~ model_columns | length ~ ' columns and the table has ' ~ table_columns | length ~ '. The table was not changed.'
    ) -%}
  {%- endif -%}

  {%- set by_lower_name = {} -%}
  {%- for name in table_columns -%}
    {%- do by_lower_name.setdefault(name | lower, []).append(name) -%}
  {%- endfor -%}

  {#- The exact name first: only Snowflake can hold two columns that differ in letter case. -#}
  {%- set matched = [] -%}
  {%- set not_in_table = [] -%}
  {%- for name in (table_columns if insert_by == 'position' else model_columns) -%}
    {%- set candidates = by_lower_name.get(name | lower, []) -%}
    {%- set match = name if name in candidates else (candidates[0] if candidates | length == 1 else none) -%}
    {%- if match is none or match in matched -%}
      {%- do not_in_table.append(name) -%}
    {%- else -%}
      {%- do matched.append(match) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- set not_in_model = table_columns | reject('in', matched) | list -%}

  {%- if not_in_table or not_in_model -%}
    {%- set differences = [] -%}
    {%- if not_in_table -%}
      {%- do differences.append('Returned by the model but not in the table: ' ~ not_in_table | join(', ') ~ '.') -%}
    {%- endif -%}
    {%- if not_in_model -%}
      {%- do differences.append('In the table but not returned by the model: ' ~ not_in_model | join(', ') ~ '.') -%}
    {%- endif -%}
    {%- do exceptions.raise_compiler_error(
      'Truncate and insert into ' ~ relation ~ ' stopped, because the model and the table have different columns. '
      ~ differences | join(' ')
      ~ ' The table was not changed. Make the columns match, or rebuild the table once with write mode overwrite or a full refresh.'
      ~ (" To insert by position instead, set truncate_insert_by='position' in the model's config."
         if model_columns | length == table_columns | length else '')
    ) -%}
  {%- endif -%}

  {#- Not every adapter escapes a quote character inside a name. -#}
  {%- set quoted = [] -%}
  {%- for name in matched -%}
    {%- set quotes = adapter.quote('') -%}
    {%- do quoted.append(quotes[0] ~ name | replace(quotes[0], quotes) ~ quotes[0]) -%}
  {%- endfor -%}
  {{ return(quoted) }}
{% endmacro %}


{% macro prophecy_truncate_relation(relation) %}
  {{ return(adapter.dispatch('prophecy_truncate_relation', 'prophecy_basics')(relation)) }}
{% endmacro %}


{% macro default__prophecy_truncate_relation(relation) %}
  {%- do adapter.truncate_relation(relation) -%}
{% endmacro %}


{% macro bigquery__prophecy_truncate_relation(relation) %}
  {% call statement('truncate_relation') -%}
    truncate table {{ relation.render() }}
  {%- endcall %}
{% endmacro %}

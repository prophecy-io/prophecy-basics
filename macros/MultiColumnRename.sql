{#
  MultiColumnRename Macro Gem
  ===========================

  Renames multiple columns in one step—by adding a prefix or suffix, or by a
  Python expression per column—while keeping the rest of the schema in the same
  order as your metadata list.

  Parameters:
    - relation_name (list): Source relation(s).
    - columnNames (list): Columns to rename.
    - renameMethod: 'editPrefixSuffix' (needs editType 'Prefix' or suffix) or 'advancedRename'
        (evaluate customExpression with column_name replaced per column).
    - schema (list): All output column names in order (strings or objects per adapter).
    - editType, editWith: For editPrefixSuffix — prefix or suffix string.
    - customExpression: Python expression evaluated to new name for advancedRename.

  Adapter Support:
    - default__, snowflake__, duckdb__ (duckdb advancedRename uses quoted string alias)

  Depends on schema parameter:
    Yes

  Macro Call Examples (default__):
    {{ prophecy_basics.MultiColumnRename(['t'], ['old'], 'editPrefixSuffix', schema_list, 'Prefix', 'new_') }}
    {{ prophecy_basics.MultiColumnRename(['t'], ['col'], 'advancedRename', schema_list, '', '', "'ren_' + column_name") }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.MultiColumnRename(['t'], ['old'], 'editPrefixSuffix', schema_list, 'Prefix', 'new_') }}

    Resolved query (default__ — illustrative; full SELECT list follows schema order):
      select
          `old` AS `new_old`,
          `other_col`
      from t
#}
{% macro _mcr_fill_column_name(expression, name_literal) -%}
    {%- set parts = modules.re.split('\\b(column_name)\\b', expression) -%}
    {%- set filled = [] -%}
    {%- for part in parts -%}
        {%- if loop.index0 is odd -%}
            {%- do filled.append(name_literal) -%}
        {%- else -%}
            {%- do filled.append(part) -%}
        {%- endif -%}
    {%- endfor -%}
    {{- filled | join('') -}}
{%- endmacro %}


{% macro MultiColumnRename(relation_name,
    columnNames,
    renameMethod,
    schema,
    editType = '',
    editWith = '',
    customExpression='') -%}
    {{ return(adapter.dispatch('MultiColumnRename', 'prophecy_basics')(relation_name,
    columnNames,
    renameMethod,
    schema,
    editType,
    editWith,
    customExpression)) }}
{% endmacro %}


{% macro _mcr_output_columns(schema, columnNames, renamed_by_column) %}
    {%- set schema_names = [] -%}
    {%- for col_name_val in schema -%}
        {%- do schema_names.append(prophecy_basics.unquote_identifier(col_name_val)) -%}
    {%- endfor -%}
    {%- set selected_names = [] -%}
    {%- for column in columnNames -%}
        {%- do selected_names.append(prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim)) -%}
    {%- endfor -%}
    {%- set claimed = [] -%}
    {%- set output_columns = [] -%}
    {%- for col_name_val in schema -%}
        {%- set schema_name = schema_names[loop.index0] -%}
        {%- set match = {"column": none} -%}
        {%- if schema_name in renamed_by_column and schema_name not in claimed -%}
            {%- do match.update({"column": schema_name}) -%}
        {%- else -%}
            {%- for column in selected_names -%}
                {%- if column | upper == schema_name | upper and column not in schema_names and column not in claimed -%}
                    {%- do match.update({"column": column}) -%}
                    {%- break -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}

        {%- if match.column is not none -%}
            {%- do claimed.append(match.column) -%}
            {%- do output_columns.append(renamed_by_column[match.column]) -%}
        {%- else -%}
            {%- do output_columns.append(prophecy_basics.quote_identifier(col_name_val)) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(output_columns) }}
{% endmacro %}


{% macro default__MultiColumnRename(
    relation_name,
    columnNames,
    renameMethod,
    schema,
    editType = '',
    editWith = '',
    customExpression='')
%}
    {%- set renamed_columns = {} -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in columnNames -%}
        {%- set renamed_column = "" -%}
        {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
        
        {%- if renameMethod == 'editPrefixSuffix' -%}
                {%- if editType == 'Prefix' -%}
                    {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(editWith ~ column) -%}
                {%- else -%}
                    {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(column ~ editWith) -%}
                {%- endif -%}
        {%- elif renameMethod == 'advancedRename' -%}
                {%- set custom_expr_result = prophecy_basics.evaluate_expression(prophecy_basics._mcr_fill_column_name(customExpression, "'" ~ (column | replace('\\', '\\\\') | replace("'", "\\'")) ~ "'"), column) -%}
                {%- set custom_expr_result_trimmed = custom_expr_result | trim -%}
                {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(custom_expr_result_trimmed) -%}
        {%- endif -%}
        
        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in renamed_columns -%}
            {%- do renamed_columns.update({selected_name: renamed_column}) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- set output_columns = prophecy_basics._mcr_output_columns(schema, columnNames, renamed_columns) -%}

    select 
        {{ output_columns | join(',\n    ') }}
    from {{ relation_list | join(', ') }}
{% endmacro %}



{% macro snowflake__MultiColumnRename(
    relation_name,
    columnNames,
    renameMethod,
    schema,
    editType = '',
    editWith = '',
    customExpression='')
%}
    {%- set renamed_columns = {} -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in columnNames -%}
        {%- set renamed_column = "" -%}
        {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}

        {%- if renameMethod == 'editPrefixSuffix' -%}
                {%- if editType == 'Prefix' -%}
                    {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(editWith ~ column) -%}
                {%- else -%}
                    {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(column ~ editWith) -%}
                {%- endif -%}
        {%- elif renameMethod == 'advancedRename' -%}
                {%- set custom_expr_result = prophecy_basics.evaluate_expression(prophecy_basics._mcr_fill_column_name(customExpression, "'" ~ (column | replace('\\', '\\\\') | replace("'", "\\'")) ~ "'"), column) -%}
                {%- set custom_expr_result_trimmed = custom_expr_result | trim -%}
                {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(custom_expr_result_trimmed) -%}
        {%- endif -%}

        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in renamed_columns -%}
            {%- do renamed_columns.update({selected_name: renamed_column}) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- set output_columns = prophecy_basics._mcr_output_columns(schema, columnNames, renamed_columns) -%}

    select
        {{ output_columns | join(',\n    ') }}
    from {{ relation_list | join(', ') }}
{% endmacro %}

{% macro duckdb__MultiColumnRename(
    relation_name,
    columnNames,
    renameMethod,
    schema,
    editType = '',
    editWith = '',
    customExpression='')
%}
    {%- set renamed_columns = {} -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in columnNames -%}
        {%- set renamed_column = "" -%}
        {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
        
        {%- if renameMethod == 'editPrefixSuffix' -%}
                {%- if editType == 'Prefix' -%}
                    {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(editWith ~ column) -%}
                {%- else -%}
                    {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(column ~ editWith) -%}
                {%- endif -%}
        {%- elif renameMethod == 'advancedRename' -%}
                {%- set custom_expr_result = prophecy_basics.evaluate_expression(prophecy_basics._mcr_fill_column_name(customExpression, "'" ~ (column | replace("'", "''")) ~ "'"), column) -%}
                {%- set custom_expr_result_trimmed = custom_expr_result | trim -%}
                {%- set renamed_column = quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(custom_expr_result_trimmed) -%}
        {%- endif -%}
        
        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in renamed_columns -%}
            {%- do renamed_columns.update({selected_name: renamed_column}) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- set output_columns = prophecy_basics._mcr_output_columns(schema, columnNames, renamed_columns) -%}

    select 
        {{ output_columns | join(',\n    ') }}
    from {{ relation_list | join(', ') }}
{% endmacro %}
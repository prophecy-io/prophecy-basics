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


{% macro _mcr_norm(name) -%}
    {{- return(prophecy_basics.unquote_identifier(name) | trim | lower) -}}
{%- endmacro %}


{% macro _mcr_check_inputs(columnNames, renameMethod, schema, editType) -%}
    {%- if renameMethod not in ['editPrefixSuffix', 'advancedRename'] -%}
        {%- do exceptions.raise_compiler_error("MultiColumnRename: unknown rename method '" ~ renameMethod ~ "'. Use 'editPrefixSuffix' or 'advancedRename'.") -%}
    {%- endif -%}
    {%- if renameMethod == 'editPrefixSuffix' and editType not in ['Prefix', 'Suffix'] -%}
        {%- do exceptions.raise_compiler_error("MultiColumnRename: the edit type '" ~ editType ~ "' is not valid. Choose Prefix or Suffix.") -%}
    {%- endif -%}
    {%- set schema_names = [] -%}
    {%- for schema_column in schema -%}
        {%- do schema_names.append(prophecy_basics._mcr_norm(schema_column)) -%}
    {%- endfor -%}
    {%- set missing = [] -%}
    {%- for column in columnNames -%}
        {%- if prophecy_basics._mcr_norm(column) not in schema_names -%}
            {%- do missing.append(column) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if missing -%}
        {%- do exceptions.raise_compiler_error("MultiColumnRename: these selected columns are not in the input: " ~ missing | join(', ') ~ ". Deselect them or check their spelling.") -%}
    {%- endif -%}
{%- endmacro %}


{% macro _mcr_evaluated_name(filled_expression, column) -%}
    {%- set name = prophecy_basics.evaluate_expression("coalesce(cast((" ~ filled_expression ~ ") as string), '')", column) | trim -%}
    {%- if execute and name == '' -%}
        {%- do exceptions.raise_compiler_error("MultiColumnRename: the advanced rename expression gave no name for column '" ~ column ~ "'. Make sure it returns text for every selected column.") -%}
    {%- endif -%}
    {{- return(name) -}}
{%- endmacro %}


{% macro _mcr_check_duplicates(new_names, columnNames, schema) -%}
    {%- set new_name_by_column = {} -%}
    {%- for column in columnNames -%}
        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in new_name_by_column -%}
            {%- do new_name_by_column.update({selected_name: new_names[loop.index0] | trim}) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- set targets = prophecy_basics._mcr_rename_targets(schema, columnNames) -%}
    {%- set seen = [] -%}
    {%- for schema_column in schema -%}
        {%- set target = targets[loop.index0] -%}
        {%- set output_name = new_name_by_column[target] if target is not none else (prophecy_basics.unquote_identifier(schema_column) | trim) -%}
        {%- if output_name | lower in seen -%}
            {%- do exceptions.raise_compiler_error("MultiColumnRename: two output columns would be named '" ~ output_name ~ "'. Change the prefix, suffix or expression, or deselect a column.") -%}
        {%- endif -%}
        {%- do seen.append(output_name | lower) -%}
    {%- endfor -%}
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


{% macro _mcr_rename_targets(schema, columnNames) %}
    {%- set schema_names = [] -%}
    {%- for col_name_val in schema -%}
        {%- do schema_names.append(prophecy_basics.unquote_identifier(col_name_val)) -%}
    {%- endfor -%}
    {%- set selected_names = [] -%}
    {%- for column in columnNames -%}
        {%- do selected_names.append(prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim)) -%}
    {%- endfor -%}
    {%- set claimed = [] -%}
    {%- set targets = [] -%}
    {%- for schema_name in schema_names -%}
        {%- set match = {"column": none} -%}
        {%- if schema_name in selected_names and schema_name not in claimed -%}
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
        {%- endif -%}
        {%- do targets.append(match.column) -%}
    {%- endfor -%}
    {{ return(targets) }}
{% endmacro %}


{% macro _mcr_output_columns(schema, columnNames, renamed_by_column) %}
    {%- set targets = prophecy_basics._mcr_rename_targets(schema, columnNames) -%}
    {%- set output_columns = [] -%}
    {%- for col_name_val in schema -%}
        {%- set target = targets[loop.index0] -%}
        {%- if target is not none -%}
            {%- do output_columns.append(renamed_by_column[target]) -%}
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
    {%- do prophecy_basics._mcr_check_inputs(columnNames, renameMethod, schema, editType) -%}
    {%- set renamed_columns = {} -%}
    {%- set new_names = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in columnNames -%}
        {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
        {%- if renameMethod == 'editPrefixSuffix' -%}
            {%- set new_name = (editWith ~ column) if editType == 'Prefix' else (column ~ editWith) -%}
        {%- else -%}
            {%- set new_name = prophecy_basics._mcr_evaluated_name(prophecy_basics._mcr_fill_column_name(customExpression, "'" ~ (column | replace('\\', '\\\\') | replace("'", "\\'")) ~ "'"), column) -%}
        {%- endif -%}
        {%- do new_names.append(new_name) -%}
        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in renamed_columns -%}
            {%- do renamed_columns.update({selected_name: quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(new_name)}) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if renameMethod == 'editPrefixSuffix' or execute -%}
        {%- do prophecy_basics._mcr_check_duplicates(new_names, columnNames, schema) -%}
    {%- endif -%}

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
    {%- do prophecy_basics._mcr_check_inputs(columnNames, renameMethod, schema, editType) -%}
    {%- set renamed_columns = {} -%}
    {%- set new_names = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in columnNames -%}
        {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
        {%- if renameMethod == 'editPrefixSuffix' -%}
            {%- set new_name = (editWith ~ column) if editType == 'Prefix' else (column ~ editWith) -%}
        {%- else -%}
            {%- set new_name = prophecy_basics._mcr_evaluated_name(prophecy_basics._mcr_fill_column_name(customExpression, "'" ~ (column | replace('\\', '\\\\') | replace("'", "\\'")) ~ "'"), column) -%}
        {%- endif -%}
        {%- do new_names.append(new_name) -%}
        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in renamed_columns -%}
            {%- do renamed_columns.update({selected_name: quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(new_name)}) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if renameMethod == 'editPrefixSuffix' or execute -%}
        {%- do prophecy_basics._mcr_check_duplicates(new_names, columnNames, schema) -%}
    {%- endif -%}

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
    {%- do prophecy_basics._mcr_check_inputs(columnNames, renameMethod, schema, editType) -%}
    {%- set renamed_columns = {} -%}
    {%- set new_names = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in columnNames -%}
        {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
        {%- if renameMethod == 'editPrefixSuffix' -%}
            {%- set new_name = (editWith ~ column) if editType == 'Prefix' else (column ~ editWith) -%}
        {%- else -%}
            {%- set new_name = prophecy_basics._mcr_evaluated_name(prophecy_basics._mcr_fill_column_name(customExpression, "'" ~ (column | replace("'", "''")) ~ "'"), column) -%}
        {%- endif -%}
        {%- do new_names.append(new_name) -%}
        {%- set selected_name = prophecy_basics.unquote_identifier(prophecy_basics.quote_identifier(column) | trim) -%}
        {%- if selected_name not in renamed_columns -%}
            {%- do renamed_columns.update({selected_name: quoted_column ~ " AS " ~ prophecy_basics.quote_identifier(new_name)}) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if renameMethod == 'editPrefixSuffix' or execute -%}
        {%- do prophecy_basics._mcr_check_duplicates(new_names, columnNames, schema) -%}
    {%- endif -%}

    {%- set output_columns = prophecy_basics._mcr_output_columns(schema, columnNames, renamed_columns) -%}

    select 
        {{ output_columns | join(',\n    ') }}
    from {{ relation_list | join(', ') }}
{% endmacro %}
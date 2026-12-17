{#
  DynamicSelect Macro Gem
  =======================

  Picks which columns to pull from a table before the rest of your pipeline runs:
  either by data type (for example "give me all strings and integers") or by a
  rule you write so only matching columns are included.

  Parameters:
    - relation_name (list): Source relation(s) as strings, e.g. ['my_table'] (no ref()).
    - schema (list of dicts): Each column has at least name, dataType; column_index is added internally.
    - targetTypes (list): Types to keep when selectUsing is not SELECT_EXPR, written as in the schema,
        e.g. "String", "Integer" (matching ignores case).
    - selectUsing (string): "SELECT_FIELD_TYPES" (written by the gem) — include column if dataType is in targetTypes;
        "SELECT_EXPR" — evaluate customExpression per column. Any other value selects by type.
    - customExpression (string): SQL boolean expression evaluated on the warehouse (not Python). Placeholders are
        replaced per column: column_name, column_type (e.g. String, Integer; case-sensitive), field_number (0-based column position).
        A column is included when the expression is true, e.g. column_type = 'String'.

  Adapter Support:
    - default__ (backtick identifiers), snowflake__ (type remap + quote_identifier),
      bigquery__ (type remap, e.g. Struct -> Record, + backtick identifiers), duckdb__ (case-insensitive types)

  Depends on schema parameter:
    Yes

  Macro Call Examples (default__):
    {{ prophecy_basics.DynamicSelect(['my_table'], schema, ["String", "Integer"], 'SELECT_FIELD_TYPES', '') }}
    {{ prophecy_basics.DynamicSelect(['my_table'], schema, [], 'SELECT_EXPR', "column_name like 'id%'") }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.DynamicSelect(['my_table'], schema, ["String", "Integer"], 'SELECT_FIELD_TYPES', '') }}

    Resolved query (default__ — depends on schema; example when `id` is integer and `name` is string):
      SELECT `id`, `name` FROM my_table

    Resolved query (default__ — when no column dataTypes match targetTypes):
      SELECT NULL AS no_columns_matched FROM my_table
#}
{% macro DynamicSelect(relation_name, schema, targetTypes, selectUsing, customExpression='') -%}
    {{ return(adapter.dispatch('DynamicSelect', 'prophecy_basics')(relation_name, schema, targetTypes, selectUsing, customExpression)) }}
{% endmacro %}


{%- macro default__DynamicSelect(relation_name, schema, targetTypes, selectUsing, customExpression='') -%}

    {%- set enriched_schema = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in schema -%}
        {# Create a copy of the column dictionary #}
        {%- set new_column = {} -%}
        {%- for key, value in column.items() -%}
            {%- do new_column.update({key: value}) -%}
        {%- endfor -%}
        {# Add the column_index key using loop.index0 #}
        {%- do new_column.update({"column_index": loop.index0}) -%}
        {%- do enriched_schema.append(new_column) -%}
    {%- endfor -%}

    {%- set selected_columns = [] -%}
    {%- for column in enriched_schema -%}
        {%- if selectUsing == 'SELECT_EXPR' -%}
                {%- set expression_to_evaluate = customExpression -%}

                {%- if "column_name" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_name", "'" ~ column["name"] ~ "'") -%}
                {%- endif -%}

                {%- if "column_type" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_type", "'" ~ column["dataType"] ~ "'") -%}
                {%- endif -%}

                {%- if "field_number" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "field_number", "'" ~ column["column_index"] ~ "'") -%}
                {%- endif -%}

                {%- set evaluation_result = prophecy_basics.evaluate_expression(expression_to_evaluate) | trim -%}

                {# Only add column if the evaluation result is true #}
                {%- if evaluation_result == "True" -%}
                    {%- do selected_columns.append("`" ~ column["name"] ~ "`") -%}
                {%- endif -%}
        {%- else -%}
            {# If no custom expression, select columns based on target types (case-insensitive) #}
            {%- set column_type_upper = (column["dataType"] or '') | upper -%}
            {%- set base_type_upper = (column["dataType"] or '').split('(')[0] | trim | upper -%}
            {%- set target_types_upper = targetTypes | map('upper') | list -%}
            {%- if column_type_upper in target_types_upper or base_type_upper in target_types_upper -%}
                {%- do selected_columns.append("`" ~ column["name"] ~ "`") -%}
            {%- endif -%}
        {%- endif -%}
    {%- endfor -%}

    {# Build and return the SELECT statement #}
    {%- if selected_columns -%}
        SELECT {{ selected_columns | join(', ') }} FROM {{ relation_list | join(', ') }}
    {%- else -%}
        SELECT NULL AS no_columns_matched FROM {{ relation_list | join(', ') }}
    {%- endif -%}
{%- endmacro -%}

{%- macro snowflake__DynamicSelect(relation_name, schema, targetTypes, selectUsing, customExpression='') -%}

    {%- set enriched_schema = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in schema -%}
        {# Create a copy of the column dictionary #}
        {%- set new_column = {} -%}
        {%- for key, value in column.items() -%}
            {%- do new_column.update({key: value}) -%}
        {%- endfor -%}
        {# Add the column_index key using loop.index0 #}
        {%- do new_column.update({"column_index": loop.index0}) -%}
        {%- do enriched_schema.append(new_column) -%}
    {%- endfor -%}

    {# Remap Databricks-style targetTypes to Snowflake schema types #}
    {%- set convert_to_snowflake = {
        "Integer": "Number", "Long": "Number", "Short": "Number", "Byte": "Number",
        "Decimal": "Number", "Numeric": "Number","Number": "Number",
        "Float": "Float", "Double": "Float",
        "String": "String", "Boolean": "Boolean", "Binary": "Binary",
        "Date": "Date", "Timestamp": "Timestamp", "Struct": "Variant", "Variant": "Variant"
    } -%}
    {%- set snowflake_target_types = [] -%}
    {%- for t in targetTypes -%}
        {%- set mapped = convert_to_snowflake[t] if t in convert_to_snowflake else t -%}
        {%- if mapped not in snowflake_target_types -%}
            {%- do snowflake_target_types.append(mapped) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- set selected_columns = [] -%}
    {%- for column in enriched_schema -%}
        {%- if selectUsing == 'SELECT_EXPR' -%}
                {# Snowflake drops the backslash in an unrecognized escape #}
                {%- set expression_to_evaluate = customExpression | replace("\\", "\\\\") -%}

                {%- if "column_name" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_name", "'" ~ column["name"] ~ "'") -%}
                {%- endif -%}

                {%- if "column_type" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_type", "'" ~ column["dataType"] ~ "'") -%}
                {%- endif -%}

                {%- if "field_number" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "field_number", "'" ~ column["column_index"] ~ "'") -%}
                {%- endif -%}

                {%- set evaluation_result = prophecy_basics.evaluate_expression(expression_to_evaluate) | trim -%}

                {# Only add column if the evaluation result is true #}
                {%- if evaluation_result == "True" -%}
                    {%- do selected_columns.append(prophecy_basics.quote_identifier(column["name"])) -%}
                {%- endif -%}
        {%- else -%}
            {# Case-insensitive match against either the original or Snowflake-remapped target types #}
            {%- set column_type_upper = (column["dataType"] or '') | upper -%}
            {%- set base_type_upper = (column["dataType"] or '').split('(')[0] | trim | upper -%}
            {%- set snowflake_target_types_upper = snowflake_target_types | map('upper') | list -%}
            {%- set original_target_types_upper = targetTypes | map('upper') | list -%}
            {%- set all_target_types_upper = (snowflake_target_types_upper + original_target_types_upper) | unique | list -%}
            {%- if column_type_upper in all_target_types_upper or base_type_upper in all_target_types_upper -%}
                {%- do selected_columns.append(prophecy_basics.quote_identifier(column["name"])) -%}
            {%- endif -%}
        {%- endif -%}
    {%- endfor -%}

    {# Build and return the SELECT statement #}
    {%- if selected_columns -%}
        SELECT {{ selected_columns | join(', ') }} FROM {{ relation_list | join(', ') }}
    {%- else -%}
        SELECT NULL AS no_columns_matched FROM {{ relation_list | join(', ') }}
    {%- endif -%}
{%- endmacro -%}

{%- macro bigquery__DynamicSelect(relation_name, schema, targetTypes, selectUsing, customExpression='') -%}

    {%- set bt = "`" -%}
    {%- set enriched_schema = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in schema -%}
        {# Create a copy of the column dictionary #}
        {%- set new_column = {} -%}
        {%- for key, value in column.items() -%}
            {%- do new_column.update({key: value}) -%}
        {%- endfor -%}
        {# Add the column_index key using loop.index0 #}
        {%- do new_column.update({"column_index": loop.index0}) -%}
        {%- do enriched_schema.append(new_column) -%}
    {%- endfor -%}

    {# Remap Databricks-style targetTypes to BigQuery schema types (legacy and GoogleSQL names) #}
    {%- set convert_to_bigquery = {
        "Integer": ["Integer", "Int64"], "Long": ["Integer", "Int64"],
        "Short": ["Integer", "Int64"], "Byte": ["Integer", "Int64"],
        "Decimal": ["Numeric", "BigNumeric"], "Numeric": ["Numeric", "BigNumeric"],
        "Float": ["Float", "Float64"], "Double": ["Float", "Float64"],
        "String": ["String"], "Boolean": ["Boolean", "Bool"], "Binary": ["Bytes"],
        "Date": ["Date"], "Timestamp": ["Timestamp"], "Struct": ["Record", "Struct"]
    } -%}
    {%- set bigquery_target_types = [] -%}
    {%- for t in targetTypes -%}
        {%- set mapped_list = convert_to_bigquery[t] if t in convert_to_bigquery else [t] -%}
        {%- for mapped in mapped_list -%}
            {%- if mapped not in bigquery_target_types -%}
                {%- do bigquery_target_types.append(mapped) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}

    {%- set selected_columns = [] -%}
    {%- for column in enriched_schema -%}
        {%- if selectUsing == 'SELECT_EXPR' -%}
                {# BigQuery rejects unrecognized escapes like '\d' in string literals #}
                {%- set expression_to_evaluate = customExpression | replace("\\", "\\\\") -%}

                {%- if "column_name" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_name", "'" ~ column["name"] ~ "'") -%}
                {%- endif -%}

                {%- if "column_type" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_type", "'" ~ column["dataType"] ~ "'") -%}
                {%- endif -%}

                {%- if "field_number" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "field_number", "'" ~ column["column_index"] ~ "'") -%}
                {%- endif -%}

                {%- set evaluation_result = prophecy_basics.evaluate_expression(expression_to_evaluate) | trim -%}

                {# Only add column if the evaluation result is true #}
                {%- if evaluation_result == "True" -%}
                    {%- do selected_columns.append(bt ~ column["name"] ~ bt) -%}
                {%- endif -%}
        {%- else -%}
            {# Case-insensitive match against either the original or BigQuery-remapped target types #}
            {%- set column_type_upper = (column["dataType"] or '') | upper -%}
            {%- set base_type_upper = (column["dataType"] or '').split('(')[0].split('<')[0] | trim | upper -%}
            {%- set bigquery_target_types_upper = bigquery_target_types | map('upper') | list -%}
            {%- set original_target_types_upper = targetTypes | map('upper') | list -%}
            {%- set all_target_types_upper = (bigquery_target_types_upper + original_target_types_upper) | unique | list -%}
            {%- if column_type_upper in all_target_types_upper or base_type_upper in all_target_types_upper -%}
                {%- do selected_columns.append(bt ~ column["name"] ~ bt) -%}
            {%- endif -%}
        {%- endif -%}
    {%- endfor -%}

    {# Build and return the SELECT statement #}
    {%- if selected_columns -%}
        SELECT {{ selected_columns | join(', ') }} FROM {{ relation_list | join(', ') }}
    {%- else -%}
        SELECT NULL AS no_columns_matched FROM {{ relation_list | join(', ') }}
    {%- endif -%}
{%- endmacro -%}

{%- macro duckdb__DynamicSelect(relation_name, schema, targetTypes=[], selectUsing='SELECT_TYPES', customExpression='') -%}
{#
  Dynamic column selection macro for DuckDB - handles both expression-based and type-based selection.
  
  Args:
    relation_name (list): Relation names as strings, e.g. ['my_table'] (no ref())
    schema: List of column dictionaries with 'name' and 'dataType' keys
    targetTypes: List of data types to select (for type mode) - case-insensitive
    selectUsing: Selection mode - 'SELECT_EXPR' or 'SELECT_FIELD_TYPES' (anything else selects by type)
    customExpression: SQL boolean expression evaluated on the warehouse (not Python), for SELECT_EXPR mode;
      placeholders: column_name, column_type (e.g. String, Integer; case-sensitive), field_number
  
  Returns:
    SELECT statement with dynamically selected columns
  
  Examples:
    Type mode: {{ DynamicSelect(['my_table'], schema, ["String", "Integer"], 'SELECT_FIELD_TYPES') }}
    Expression mode: {{ DynamicSelect(['my_table'], schema, [], 'SELECT_EXPR', "column_name like '%user%'") }}
#}

    {%- set enriched_schema = [] -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- for column in schema -%}
        {# Create a copy of the column dictionary #}
        {%- set new_column = {} -%}
        {%- for key, value in column.items() -%}
            {%- do new_column.update({key: value}) -%}
        {%- endfor -%}
        {# Add the column_index key using loop.index0 #}
        {%- do new_column.update({"column_index": loop.index0}) -%}
        {%- do enriched_schema.append(new_column) -%}
    {%- endfor -%}

    {%- set selected_columns = [] -%}
    {%- for column in enriched_schema -%}
        {%- if selectUsing == 'SELECT_EXPR' -%}
                {%- set expression_to_evaluate = customExpression -%}

                {%- if "column_name" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_name", "'" ~ column["name"] ~ "'") -%}
                {%- endif -%}

                {%- if "column_type" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "column_type", "'" ~ column["dataType"] ~ "'") -%}
                {%- endif -%}

                {%- if "field_number" in expression_to_evaluate -%}
                    {%- set expression_to_evaluate = expression_to_evaluate.replace(
                        "field_number", column["column_index"] | string) -%}
                {%- endif -%}

                {%- set evaluation_result = prophecy_basics.evaluate_expression(expression_to_evaluate) | trim -%}

                {# Only add column if the evaluation result is true #}
                {%- if evaluation_result | lower == "true" -%}
                    {%- do selected_columns.append(prophecy_basics.quote_identifier(column["name"])) -%}
                {%- endif -%}
        {%- else -%}
            {# If no custom expression, select columns based on target types (case-insensitive) #}
            {%- set column_type_upper = column["dataType"] | upper -%}
            {%- set base_type_upper = (column["dataType"] or '').split('(')[0] | trim | upper -%}
            {%- set target_types_upper = targetTypes | map('upper') | list -%}
            {%- if column_type_upper in target_types_upper or base_type_upper in target_types_upper -%}
                {%- do selected_columns.append(prophecy_basics.quote_identifier(column["name"])) -%}
            {%- endif -%}
        {%- endif -%}
    {%- endfor -%}

    {# Build and return the SELECT statement #}
    {%- if selected_columns -%}
        SELECT {{ selected_columns | join(', ') }} FROM {{ relation_list | join(', ') }}
    {%- else -%}
        SELECT NULL AS no_columns_matched FROM {{ relation_list | join(', ') }}
    {%- endif -%}
{%- endmacro -%}

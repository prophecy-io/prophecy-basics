{#
  JSONParse Macro Gem
  ===================

  Turns a JSON text column into structured columns (nested struct) using a schema
  you provide or infer from a sample record, flattens it vertically into
  key/value rows, or returns the table unchanged when parsing is turned off.

  Parameters:
    - relation_name (list): Source relation(s).
    - columnName: Column to parse; empty → SELECT *.
    - parsingMethod:
        Horizontal (struct) parsing:
          'parseFromSchema' (needs sampleSchema), 'parseFromSampleRecord' (needs sampleRecord),
          'none' or empty → pass-through.
        Vertical flattening (Databricks only):
          'output_single_string_field', 'output_datatype_specific_field',
          'output_unnest_json_field', 'output_flatten_array'.
        Other values → compiler error.
    - sampleRecord, sampleSchema: DDL/sample JSON string for Spark from_json.
    Vertical flattening always adds a `Record` column numbering the output rows 1, 2, 3, ... and an
    `index` column numbering the input records 1, 2, 3, ... (every row from the same input record shares it).
    - max_recurse_limit (vertical only): MAX RECURSION LEVEL for the recursive CTE; empty → engine default.
    - remaining_cols (vertical only): Comma separated input columns, other than columnName, to carry through.
    - max_depth (vertical only): Depth limit for 'output_unnest_json_field' and 'output_flatten_array'.

  Adapter Support:
    - default__ (from_json, backticks; vertical flattening via variant_explode)
    - snowflake__ (PARSE_JSON), duckdb__ (json_extract): horizontal parsing only

  Depends on schema parameter:
    No

  Macro Call Examples (default__):
    {{ prophecy_basics.JSONParse(['t'], 'payload', 'parseFromSchema', '', '{"type":"struct","fields":[...]}') }}
    {{ prophecy_basics.JSONParse(['t'], 'payload', 'parseFromSampleRecord', '{"a":1}', '') }}
    {{ prophecy_basics.JSONParse(['t'], '', 'none', '', '') }}
    {{ prophecy_basics.JSONParse(['t'], 'payload', 'output_single_string_field', '', '', '', 'id, name') }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.JSONParse(['t'], 'payload', 'parseFromSchema', '', '{"type":"struct","fields":[...]}') }}

    Resolved query (default__ — schema string shortened):
      select
          *,
          from_json(`payload`, '{"type":"struct","fields":[...]}') as `payload_parsed`
      from t
#}
{% macro JSONParse(relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema,
    max_recurse_limit='',
    remaining_cols='',
    max_depth=1) -%}
    {{ return(adapter.dispatch('JSONParse', 'prophecy_basics')(relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema,
    max_recurse_limit,
    remaining_cols,
    max_depth)) }}
{% endmacro %}


{%- macro _JSONParse_backtick(name) -%}
    {{ return("`" ~ (name | string | replace("`", "``")) ~ "`") }}
{%- endmacro -%}


{%- macro _JSONParse_vertical_methods() -%}
    {{ return(['output_single_string_field', 'output_datatype_specific_field', 'output_unnest_json_field', 'output_flatten_array']) }}
{%- endmacro -%}


{% macro default__JSONParse(
    relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema,
    max_recurse_limit='',
    remaining_cols='',
    max_depth=1
) %}

    {{ log("Parsing JSON using method: " ~ parsingMethod, info=True) }}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {%- if parsingMethod in prophecy_basics._JSONParse_vertical_methods() -%}
        {{ prophecy_basics._JSONParse_vertical(relation_list | join(', '), columnName, parsingMethod, max_recurse_limit, remaining_cols, max_depth) }}

    {%- elif not columnName or columnName | trim == '' -%}
        select * from {{ relation_list | join(', ') }}

    {%- elif parsingMethod == 'parseFromSchema' and (not sampleSchema or sampleSchema | trim == '') -%}
        select * from {{ relation_list | join(', ') }}

    {%- elif parsingMethod == 'parseFromSampleRecord' and (not sampleRecord or sampleRecord | trim == '') -%}
        select * from {{ relation_list | join(', ') }}

    {%- else -%}
        {%- set quoted_col = prophecy_basics._JSONParse_backtick(columnName) -%}
        {%- set alias_col = prophecy_basics._JSONParse_backtick(columnName ~ '_parsed') -%}

        {%- if parsingMethod == 'parseFromSchema' -%}
            select
                *,
                from_json({{ quoted_col }}, '{{ sampleSchema | replace("\n", " ") }}') as {{ alias_col }}
            from {{ relation_list | join(', ') }}

        {%- elif parsingMethod == 'parseFromSampleRecord' -%}
            select
                *,
                from_json({{ quoted_col }}, schema_of_json('{{ sampleRecord | replace("\n", " ") }}')) as {{ alias_col }}
            from {{ relation_list | join(', ') }}

        {%- elif parsingMethod == 'none' or not parsingMethod -%}
            select * from {{ relation_list | join(', ') }}

        {%- else -%}
            {{ exceptions.raise_compiler_error(
                "Invalid parsingMethod: '" ~ parsingMethod ~ "'. Expected 'parseFromSchema', 'parseFromSampleRecord', 'none', or one of " ~ prophecy_basics._JSONParse_vertical_methods() | join(', ') ~ "."
            ) }}
        {%- endif -%}
    {%- endif -%}

{% endmacro %}


{#- Vertical flattening: explodes the JSON column into one row per path using a recursive CTE (Databricks variant functions). -#}
{% macro _JSONParse_vertical(model, json_column, JSONParse_method, max_recurse_limit, remaining_cols, max_depth=1) %}

      {%- set level_condition = '' -%}
      {%- if JSONParse_method == 'output_unnest_json_field' or JSONParse_method == 'output_flatten_array' -%}
        {% set level_condition = 'AND depth < ' ~ max_depth %}
      {%- endif -%}

      {%- set array_condition = '' -%}
      {%- if JSONParse_method == 'output_flatten_array' -%}
        {% set array_condition = 'AND try_cast(value as array<variant>) is not null ' %}
      {%- endif -%}

      {%- set json_col = prophecy_basics._JSONParse_backtick(json_column) -%}
      {%- set carried_cols = [] -%}
      {%- if '`' in remaining_cols -%}
          {#- hand-written calls that quote their own columns are used as written -#}
          {%- do carried_cols.append(remaining_cols | trim) -%}
      {%- else -%}
          {%- for col in remaining_cols.split(',') | map('trim') | reject('equalto', '') -%}
              {%- do carried_cols.append(prophecy_basics._JSONParse_backtick(col)) -%}
          {%- endfor -%}
      {%- endif -%}
      {%- set remaining_cols_param = "" -%}
      {%- if carried_cols -%}
          {%- set remaining_cols_param = carried_cols | join(", ") ~ ", " -%}
      {%- endif -%}

      {#- Record column: numbers the input records 1, 2, 3, ... so the flattened rows can be traced back to their record -#}
      {%- set record_id_col = '`index`' -%}
      {#- index goes first so the output starts with Record, index -#}
      {%- set remaining_cols_final_cols = record_id_col ~ ', ' ~ remaining_cols_param -%}
      {%- set remaining_cols_param = 'row_number() over(order by ' ~ json_col ~ ') AS ' ~ record_id_col ~ ', ' ~ remaining_cols_param -%}

      {%- set recurse_max_level_cond = '' -%}
      {%- set recurse_limit = (max_recurse_limit or '') | string | trim -%}
      {%- if recurse_limit != '' -%}
          {%- if not recurse_limit.isdigit() or recurse_limit | int < 1 -%}
              {{ exceptions.raise_compiler_error("JSONParse: max recurse limit must be a positive whole number, got '" ~ recurse_limit ~ "'.") }}
          {%- endif -%}
          {%- set recurse_max_level_cond = ' MAX RECURSION LEVEL ' ~ recurse_limit -%}
      {%- endif -%}


      WITH RECURSIVE json_flatten_levels{{ recurse_max_level_cond }} AS (
      -- Base case: start from the root struct/array, at depth 0
      SELECT {{ remaining_cols_param }} '' as path, '' as op_path,
      try_parse_json({{ json_col }}) AS value, try_parse_json({{ json_col }}) as parsed_variant_js,
      0 AS depth
      FROM {{ model }}
      UNION ALL
      -- Recursive step:
      -- For each struct/array, variant_explode
      -- and recurse into them, increasing the depth by 1
      SELECT {{ remaining_cols_final_cols }}
      case when path = '' and k is NULL then concat('[', pos, ']')
          when path = '' and k is not NULL then k
          when path <> '' and k is NULL then concat(path, '[', pos, ']')
          when path <> '' and k is not NULL then concat(path, '.', k)
          end as path,
      case when op_path = '' and k is NULL then pos
          when op_path = '' and k is not NULL then k
          when op_path <> '' and k is NULL then concat(op_path, '.', pos)
          when op_path <> '' and k is not NULL then concat(op_path, '.', k)
          end as op_path,
      report, parsed_variant_js,
      depth + 1
        FROM json_flatten_levels
        JOIN LATERAL variant_explode(value) AS t (pos, k, report)
      WHERE value IS NOT NULL {{ level_condition }} {{ array_condition }}
      )

      , all_levels_cte AS (
        SELECT
          {{ remaining_cols_final_cols }}
          path,
          op_path,
          value,
          parsed_variant_js,
          depth as level_num,
          schema_of_variant(try_variant_get(parsed_variant_js,
    CASE WHEN path IS NULL OR path = '' THEN '$'
         WHEN path RLIKE '^\\[\\d+\\]' THEN concat('$', path)
         ELSE concat('$.', path) END)) as inferred_datatype
        FROM json_flatten_levels
        WHERE path IS NOT NULL AND path <> ''
        ORDER BY {{ record_id_col }}
      )

      {#- Record column: numbers every output row 1, 2, 3, ... (ordered by input record, then position in it) -#}
      {%- if JSONParse_method == 'output_flatten_array' -%}
        {%- set record_order = record_id_col ~ ', ' ~ prophecy_basics._JSONParse_backtick(json_column ~ '_idx') -%}
      {%- else -%}
        {%- set record_order = record_id_col ~ ', JSON_Name' -%}
      {%- endif -%}

      , json_flatten_output AS (
      {%- if JSONParse_method == 'output_datatype_specific_field' -%}
        select {{ remaining_cols_final_cols }} cast(op_path as string) as JSON_Name,
          case when inferred_datatype = 'STRING' then value::string else null end as JSON_ValueString,
          case when inferred_datatype = 'BIGINT' then value::int else null end as JSON_ValueInt,
          case when inferred_datatype RLIKE '^DECIMAL' then value::float else null end as JSON_ValueFloat,
          case when inferred_datatype = 'BOOLEAN' then value::boolean else null end as JSON_ValueBool
        from all_levels_cte where inferred_datatype in ('STRING', 'BIGINT', 'BOOLEAN') or inferred_datatype RLIKE '^DECIMAL'

      {%- elif JSONParse_method == 'output_single_string_field' -%}
        select {{ remaining_cols_final_cols }} cast(op_path as string) as JSON_Name, value::string as JSON_ValueString
        from all_levels_cte where inferred_datatype in ('STRING', 'BIGINT', 'BOOLEAN') or inferred_datatype RLIKE '^DECIMAL'

      {%- elif JSONParse_method == 'output_unnest_json_field' -%}
        select {{ remaining_cols_final_cols }} cast(op_path as string) as JSON_Name, value::string as JSON_ValueString
        from all_levels_cte

      {%- elif JSONParse_method == 'output_flatten_array' -%}
        select {{ remaining_cols_final_cols }} value::string as {{ prophecy_basics._JSONParse_backtick(json_column ~ '_flatten') }}, try_cast(substring(path, 2, length(path)-2) as int) + 1 as {{ prophecy_basics._JSONParse_backtick(json_column ~ '_idx') }} from all_levels_cte
          UNION ALL
        {# rows that are not arrays, NULL, or empty arrays ([]) produce no elements above: keep each as one row with NULLs #}
        select {{ remaining_cols_final_cols }} null, null from (select {{ remaining_cols_param }} try_parse_json({{ json_col }}) as parsed_variant_js from {{ model }}) as tmp where try_cast(tmp.parsed_variant_js as array<variant>) is null or size(try_cast(tmp.parsed_variant_js as array<variant>)) = 0
      {%- endif %}
      )

      select row_number() over(order by {{ record_order }}) as `Record`, * from json_flatten_output

{% endmacro %}

{% macro snowflake__JSONParse(
    relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema,
    max_recurse_limit='',
    remaining_cols='',
    max_depth=1
    ) %}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {%- if parsingMethod in prophecy_basics._JSONParse_vertical_methods() -%}
        {{ exceptions.raise_compiler_error("JSONParse: vertical flattening ('" ~ parsingMethod ~ "') is only supported on Databricks.") }}
    {%- elif columnName -%}
        select
            *,
            PARSE_JSON("{{ columnName | replace('"', '""') }}") as "{{ (columnName ~ '_parsed') | replace('"', '""') }}"
        from {{ relation_list | join(', ') }}
    {%- else -%}
        select * from {{ relation_list | join(', ') }}
    {%- endif -%}

{% endmacro %}

{%- macro duckdb__JSONParse(relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema,
    max_recurse_limit='',
    remaining_cols='',
    max_depth=1) -%}

    {{ log("Parsing JSON using method: " ~ parsingMethod, info=True) }}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {%- if parsingMethod in prophecy_basics._JSONParse_vertical_methods() -%}
        {{ exceptions.raise_compiler_error("JSONParse: vertical flattening ('" ~ parsingMethod ~ "') is only supported on Databricks.") }}

    {%- elif not columnName or columnName | trim == '' -%}
        select * from {{ relation_list | join(', ') }}

    {%- elif parsingMethod == 'parseFromSchema' and (not sampleSchema or sampleSchema | trim == '') -%}
        select * from {{ relation_list | join(', ') }}

    {%- elif parsingMethod == 'parseFromSampleRecord' and (not sampleRecord or sampleRecord | trim == '') -%}
        select * from {{ relation_list | join(', ') }}

    {%- else -%}
        {%- set quoted_col = prophecy_basics.quote_identifier(columnName) -%}
        {%- set alias_col = prophecy_basics.quote_identifier(columnName ~ '_parsed') -%}

        {%- if parsingMethod == 'parseFromSchema' -%}
            select
                *,
                json_extract({{ quoted_col }}, '$') as {{ alias_col }}
            from {{ relation_list | join(', ') }}

        {%- elif parsingMethod == 'parseFromSampleRecord' -%}
            select
                *,
                json_extract({{ quoted_col }}, '$') as {{ alias_col }}
            from {{ relation_list | join(', ') }}

        {%- elif parsingMethod == 'none' or not parsingMethod -%}
            select * from {{ relation_list | join(', ') }}

        {%- else -%}
            {{ exceptions.raise_compiler_error(
                "Invalid parsingMethod: '" ~ parsingMethod ~ "'. Expected 'parseFromSchema', 'parseFromSampleRecord', or 'none'."
            ) }}
        {%- endif -%}
    {%- endif -%}

{%- endmacro -%}

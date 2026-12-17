{#
  DataMasking Macro Gem
  =====================

  Masks or hashes sensitive values so you can share or analyze data without
  exposing originals—character masking, one-way hashes, SHA-2 digests, or a single
  hash across multiple columns. New column names can replace fields in place or
  use a prefix or suffix.

  Parameters:
    - relation_name (list): Source relation(s).
    - column_names (list): Target columns.
    - remaining_columns: Unquoted column list for default__ SELECT list when not using SELECT * pattern
        (snowflake__/duckdb__ use quote_column_list where applicable).
    - masking_method (string): "mask" (Databricks mask() with char params), "hash"
      (multi-arg hash for combinedHash_substitute), "sha2" (sha2(..., sha2_bit_length)),
      or any other function name used as literal SQL function for per-column calls.
    - upper_char_substitute, lower_char_substitute, digit_char_substitute, other_char_substitute:
        Passed to mask(); use "NULL" to skip a category (default__).
    - sha2_bit_length: Bits for sha2 (e.g. 256).
    - masked_column_add_method: "inplace_substitute" | "prefix_suffix_substitute" |
        "combinedHash_substitute" (hash across column_names into combined_hash_column_name).
    - prefix_suffix_opt / prefix_suffix_val: New column naming when not inplace.
    - combined_hash_column_name: Output alias for combined hash.

  Adapter Support:
    - default__ (Databricks mask/hash/sha2), snowflake__, duckdb__ (regex-based mask, HASH/SHA2/sha256, etc.)

  Depends on schema parameter:
    No

  Macro Call Examples (default__):
    {{ prophecy_basics.DataMasking(['t'], ['email'], '"id"', 'mask', 'X', 'x', '0', '', 256, 'inplace_substitute', 'Prefix', '', '') }}
    {{ prophecy_basics.DataMasking(['t'], ['a','b'], '', 'hash', '', '', '', '', 256, 'combinedHash_substitute', 'Prefix', '', 'combined_h') }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.DataMasking(['t'], ['email'], '"id"', 'mask', 'X', 'x', '0', '', 256, 'inplace_substitute', 'Prefix', '', '') }}

    Resolved query (default__ — mask on email; remaining id column kept):
      WITH final_cte AS (
          SELECT `id`, mask(`email`, upperChar => 'X', lowerChar => 'x', digitChar => '0') AS `email`
          FROM t
      )
      SELECT * FROM final_cte
#}
{# Reference implementation: default__DataMasking (Databricks). DuckDB and BigQuery follow same structure and use prophecy_basics.quote_identifier throughout. #}
{% macro DataMasking(relation_name,
    column_names,
    remaining_columns,
    masking_method,
    upper_char_substitute,
    lower_char_substitute,
    digit_char_substitute,
    other_char_substitute,
    sha2_bit_length,
    masked_column_add_method,
    prefix_suffix_opt,
    prefix_suffix_val,
    combined_hash_column_name) -%}
    {{ return(adapter.dispatch('DataMasking', 'prophecy_basics')(relation_name,
    column_names,
    remaining_columns,
    masking_method,
    upper_char_substitute,
    lower_char_substitute,
    digit_char_substitute,
    other_char_substitute,
    sha2_bit_length,
    masked_column_add_method,
    prefix_suffix_opt,
    prefix_suffix_val,
    combined_hash_column_name)) }}
{% endmacro %}


{%- macro default__DataMasking(
    relation_name,
    column_names,
    remaining_columns,
    masking_method,
    upper_char_substitute,
    lower_char_substitute,
    digit_char_substitute,
    other_char_substitute,
    sha2_bit_length,
    masked_column_add_method,
    prefix_suffix_opt,
    prefix_suffix_val,
    combined_hash_column_name
) %}

    {{ log("Applying Masking-specific column operations", info=True) }}
    {%- set masking_method = masking_method | lower -%}
    {%- if masked_column_add_method == "combinedHash_substitute" and masking_method != "hash" -%}
        {{ exceptions.raise_compiler_error("Combined hash is only available with the hash method. Choose in place or prefix/suffix.") }}
    {%- endif -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {% set remaining_columns_quoted = prophecy_basics.quote_column_list(remaining_columns) %}
    {%- set withColumn_clause = [] -%}
    {%- if masking_method == "mask" -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- set args = [quoted_column] -%}

            {%- if upper_char_substitute == "NULL" -%}
                {%- do args.append("upperChar => NULL") -%}
            {%- elif upper_char_substitute != "" -%}
                {%- do args.append("upperChar => '" ~ upper_char_substitute ~ "'") -%}
            {%- endif -%}

            {%- if lower_char_substitute == "NULL" -%}
                {%- do args.append("lowerChar => NULL") -%}
            {%- elif lower_char_substitute != "" -%}
                {%- do args.append("lowerChar => '" ~ lower_char_substitute ~ "'") -%}
            {%- endif -%}

            {%- if digit_char_substitute == "NULL" -%}
                {%- do args.append("digitChar => NULL") -%}
            {%- elif digit_char_substitute != "" -%}
                {%- do args.append("digitChar => '" ~ digit_char_substitute ~ "'") -%}
            {%- endif -%}

            {%- if other_char_substitute == "NULL" -%}
                {%- do args.append("otherChar => NULL") -%}
            {%- elif other_char_substitute != "" -%}
                {%- do args.append("otherChar => '" ~ other_char_substitute ~ "'") -%}
            {%- endif -%}
            {%- set arg_string = args | join(', ') -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append("mask(" ~ arg_string ~ ") AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append("mask(" ~ arg_string ~ ") AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append("mask(" ~ arg_string ~ ") AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "hash" -%}
        {%- if masked_column_add_method == "combinedHash_substitute" -%}
            {%- set quoted_columns = [] -%}
            {%- for column in column_names -%}
                {%- do quoted_columns.append(prophecy_basics.quote_identifier(column)) -%}
            {%- endfor -%}
            {%- set arg_string = quoted_columns | join(', ') -%}
            {%- do withColumn_clause.append("hash(" ~ arg_string ~ ") AS " ~ prophecy_basics.quote_identifier(combined_hash_column_name)) -%}
        {%- else  -%}
            {% for column in column_names %}
                {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
                {%- if masked_column_add_method == "inplace_substitute" -%}
                    {%- do withColumn_clause.append("hash(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(column)) -%}
                {%- elif prefix_suffix_opt == "Prefix" -%}
                    {%- do withColumn_clause.append("hash(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
                {%- else -%}
                    {%- do withColumn_clause.append("hash(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
                {%- endif -%}
            {% endfor %}
        {%- endif -%}

    {%- elif masking_method == "sha2" -%}
        {% for column in column_names %}
            {# sha2 needs STRING/BINARY input; cast so non-string columns (INT, DATE, ...) work like other adapters #}
            {%- set quoted_column = "CAST(" ~ prophecy_basics.quote_identifier(column) ~ " AS STRING)" -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append("sha2(" ~ quoted_column ~ ", " ~ sha2_bit_length ~ ") AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append("sha2(" ~ quoted_column ~ ", " ~ sha2_bit_length ~ ") AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append("sha2(" ~ quoted_column ~ ", " ~ sha2_bit_length ~ ") AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- else -%}
        {% for column in column_names %}
            {# sha / md5 / crc32 need STRING/BINARY input; cast so non-string columns work like other adapters #}
            {%- set quoted_column = "CAST(" ~ prophecy_basics.quote_identifier(column) ~ " AS STRING)" -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append(masking_method ~ "(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append(masking_method ~ "(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append(masking_method ~ "(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- endif -%}

    {%- set select_clause_sql = withColumn_clause | join(', ') -%}

    {%- set select_cte_sql -%}
        {%- if select_clause_sql == "" -%}
            WITH final_cte AS (
                SELECT *
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif (masked_column_add_method == "prefix_suffix_substitute") or (masking_method == "hash" and masked_column_add_method == "combinedHash_substitute") -%}
            WITH final_cte AS (
                SELECT *, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif remaining_columns_quoted == "" -%}
            WITH final_cte AS (
                SELECT {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- else -%}
            WITH final_cte AS (
                SELECT {{ remaining_columns_quoted }}, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- endif -%}
    {%- endset -%}

    {%- set final_select_query = select_cte_sql ~ "\nSELECT * FROM final_cte" -%}

    {{ log("final select query is -> ", info=True) }}
    {{ log(final_select_query, info=True) }}

    {{ return(final_select_query) }}

{%- endmacro -%}

{%- macro snowflake__DataMasking(
    relation_name,
    column_names,
    remaining_columns,
    masking_method,
    upper_char_substitute,
    lower_char_substitute,
    digit_char_substitute,
    other_char_substitute,
    sha2_bit_length,
    masked_column_add_method,
    prefix_suffix_opt,
    prefix_suffix_val,
    combined_hash_column_name
) %}

    {{ log("Applying Masking-specific column operations (Snowflake)", info=True) }}
    {%- set masking_method = masking_method | lower -%}
    {%- if masked_column_add_method == "combinedHash_substitute" and masking_method != "hash" -%}
        {{ exceptions.raise_compiler_error("Combined hash is only available with the hash method. Choose in place or prefix/suffix.") }}
    {%- endif -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {%- set withColumn_clause = [] -%}

    {%- if masking_method == "mask" -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {# Build nested REGEXP_REPLACE chain for masking #}
            {%- set mask_expr = quoted_column -%}

            {%- if upper_char_substitute != "NULL" -%}
                {%- set upper_sub = upper_char_substitute if upper_char_substitute != "" else "X" -%}
                {%- set mask_expr = "REGEXP_REPLACE(" ~ mask_expr ~ ", '[A-Z]', '" ~ upper_sub ~ "')" -%}
            {%- endif -%}

            {%- if lower_char_substitute != "NULL" -%}
                {%- set lower_sub = lower_char_substitute if lower_char_substitute != "" else "x" -%}
                {%- set mask_expr = "REGEXP_REPLACE(" ~ mask_expr ~ ", '[a-z]', '" ~ lower_sub ~ "')" -%}
            {%- endif -%}

            {%- if digit_char_substitute != "NULL" -%}
                {%- set digit_sub = digit_char_substitute if digit_char_substitute != "" else "n" -%}
                {%- set mask_expr = "REGEXP_REPLACE(" ~ mask_expr ~ ", '[0-9]', '" ~ digit_sub ~ "')" -%}
            {%- endif -%}

            {%- if other_char_substitute != "NULL" and other_char_substitute != "" -%}
                {%- set mask_expr = "REGEXP_REPLACE(" ~ mask_expr ~ ", '[^A-Za-z0-9\\\\s]', '" ~ other_char_substitute ~ "')" -%}
            {%- endif -%}

            {%- set mask_expr = "CASE WHEN " ~ quoted_column ~ " IS NULL THEN NULL ELSE " ~ mask_expr ~ " END" -%}

            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append(mask_expr ~ " AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append(mask_expr ~ " AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append(mask_expr ~ " AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "hash" -%}
        {%- if masked_column_add_method == "combinedHash_substitute" -%}
            {%- set quoted_columns = [] -%}
            {%- for column in column_names -%}
                {%- do quoted_columns.append(prophecy_basics.quote_identifier(column)) -%}
            {%- endfor -%}
            {%- set arg_string = quoted_columns | join(', ') -%}
            {%- do withColumn_clause.append("HASH(" ~ arg_string ~ ") AS " ~ prophecy_basics.quote_identifier(combined_hash_column_name)) -%}
        {%- else  -%}
            {% for column in column_names %}
                {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
                {%- if masked_column_add_method == "inplace_substitute" -%}
                    {%- do withColumn_clause.append("HASH(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(column)) -%}
                {%- elif prefix_suffix_opt == "Prefix" -%}
                    {%- do withColumn_clause.append("HASH(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
                {%- else -%}
                    {%- do withColumn_clause.append("HASH(" ~ quoted_column ~ ") AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
                {%- endif -%}
            {% endfor %}
        {%- endif -%}

    {%- elif masking_method == "sha2" -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append("SHA2(CAST(" ~ quoted_column ~ " AS VARCHAR), " ~ sha2_bit_length ~ ") AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append("SHA2(CAST(" ~ quoted_column ~ " AS VARCHAR), " ~ sha2_bit_length ~ ") AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append("SHA2(CAST(" ~ quoted_column ~ " AS VARCHAR), " ~ sha2_bit_length ~ ") AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "sha" -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append("SHA1(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append("SHA1(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append("SHA1(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "md5" -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append("MD5(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append("MD5(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append("MD5(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- else -%}
        {{ exceptions.raise_compiler_error("Masking method '" ~ masking_method ~ "' is not supported in Snowflake. Supported methods: mask, hash, sha, sha2, md5.") }}
    {%- endif -%}

    {%- set select_clause_sql = withColumn_clause | join(', ') -%}
    {%- set quoted_remaining_columns_sql = prophecy_basics.quote_column_list(remaining_columns) -%}

    {%- set select_cte_sql -%}
        {%- if select_clause_sql == "" -%}
            WITH final_cte AS (
                SELECT *
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif (masked_column_add_method == "prefix_suffix_substitute") or (masking_method == "hash" and masked_column_add_method == "combinedHash_substitute") -%}
            WITH final_cte AS (
                SELECT *, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif remaining_columns == "" -%}
            WITH final_cte AS (
                SELECT {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- else -%}
            WITH final_cte AS (
                SELECT {{ quoted_remaining_columns_sql }}, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- endif -%}
    {%- endset -%}

    {%- set final_select_query = select_cte_sql ~ "\nSELECT * FROM final_cte" -%}

    {{ log("final select query is -> ", info=True) }}
    {{ log(final_select_query, info=True) }}

    {{ return(final_select_query) }}

{%- endmacro -%}

{%- macro duckdb__DataMasking(
    relation_name,
    column_names,
    remaining_columns,
    masking_method,
    upper_char_substitute,
    lower_char_substitute,
    digit_char_substitute,
    other_char_substitute,
    sha2_bit_length,
    masked_column_add_method,
    prefix_suffix_opt,
    prefix_suffix_val,
    combined_hash_column_name
) -%}

    {{ log("Applying Masking-specific column operations", info=True) }}
    {%- set masking_method = masking_method | lower -%}
    {%- if masked_column_add_method == "combinedHash_substitute" and masking_method != "hash" -%}
        {{ exceptions.raise_compiler_error("Combined hash is only available with the hash method. Choose in place or prefix/suffix.") }}
    {%- endif -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {% set remaining_columns_quoted = prophecy_basics.quote_column_list(remaining_columns) %}
    {%- set withColumn_clause = [] -%}
    {%- if masking_method == "mask" -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {# Build nested regexp_replace chain for masking (same logic as Snowflake) #}
            {%- set mask_expr = quoted_column -%}

            {%- if upper_char_substitute != "NULL" -%}
                {%- set upper_sub = upper_char_substitute if upper_char_substitute != "" else "X" -%}
                {%- set mask_expr = "regexp_replace(" ~ mask_expr ~ ", '[A-Z]', '" ~ upper_sub ~ "', 'g')" -%}
            {%- endif -%}

            {%- if lower_char_substitute != "NULL" -%}
                {%- set lower_sub = lower_char_substitute if lower_char_substitute != "" else "x" -%}
                {%- set mask_expr = "regexp_replace(" ~ mask_expr ~ ", '[a-z]', '" ~ lower_sub ~ "', 'g')" -%}
            {%- endif -%}

            {%- if digit_char_substitute != "NULL" -%}
                {%- set digit_sub = digit_char_substitute if digit_char_substitute != "" else "n" -%}
                {%- set mask_expr = "regexp_replace(" ~ mask_expr ~ ", '[0-9]', '" ~ digit_sub ~ "', 'g')" -%}
            {%- endif -%}

            {%- if other_char_substitute != "NULL" and other_char_substitute != "" -%}
                {%- set mask_expr = "regexp_replace(" ~ mask_expr ~ ", '[^A-Za-z0-9\\\\s]', '" ~ other_char_substitute ~ "', 'g')" -%}
            {%- endif -%}

            {%- set mask_expr = "CASE WHEN " ~ quoted_column ~ " IS NULL THEN NULL ELSE " ~ mask_expr ~ " END" -%}

            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append(mask_expr ~ " AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append(mask_expr ~ " AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append(mask_expr ~ " AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "sha2" -%}
        {%- if sha2_bit_length != "256" -%}
            {{ exceptions.raise_compiler_error("DuckDB only supports SHA2 with 256-bit length. sha2_bit_length=" ~ sha2_bit_length ~ " is not supported. Please use sha2_bit_length=256.") }}
        {%- endif -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append("sha256(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append("sha256(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append("sha256(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "hash" and masked_column_add_method == "combinedHash_substitute" -%}
        {%- set quoted_columns = [] -%}
        {%- for column in column_names -%}
            {%- do quoted_columns.append("CAST(" ~ prophecy_basics.quote_identifier(column) ~ " AS VARCHAR)") -%}
        {%- endfor -%}
        {%- do withColumn_clause.append("hash(" ~ quoted_columns | join(", ") ~ ") AS " ~ prophecy_basics.quote_identifier(combined_hash_column_name)) -%}

    {%- else -%}
        {%- if masking_method == "crc32" -%}
            {{ exceptions.raise_compiler_error("crc32 is not supported in duckdb") }}
        {%- endif -%}

        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- if masking_method == "sha" -%}
                    {%- do withColumn_clause.append("sha1(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column)) -%}
                {%- else -%}
                    {%- do withColumn_clause.append(masking_method ~ "(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column)) -%}
                {%- endif -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- if masking_method == "sha" -%}
                    {%- do withColumn_clause.append("sha1(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
                {%- else -%}
                    {%- do withColumn_clause.append(masking_method ~ "(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
                {%- endif -%}
            {%- else -%}
                {%- if masking_method == "sha" -%}
                    {%- do withColumn_clause.append("sha1(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
                {%- else -%}
                    {%- do withColumn_clause.append(masking_method ~ "(CAST(" ~ quoted_column ~ " AS VARCHAR)) AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
                {%- endif -%}
            {%- endif -%}
        {% endfor %}

    {%- endif -%}

    {%- set select_clause_sql = withColumn_clause | join(', ') -%}

    {%- set select_cte_sql -%}
        {%- if select_clause_sql == "" -%}
            WITH final_cte AS (
                SELECT *
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif (masked_column_add_method == "prefix_suffix_substitute") or (masking_method == "hash" and masked_column_add_method == "combinedHash_substitute") -%}
            WITH final_cte AS (
                SELECT *, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif remaining_columns_quoted == "" -%}
            WITH final_cte AS (
                SELECT {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- else -%}
            WITH final_cte AS (
                SELECT {{ remaining_columns_quoted }}, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- endif -%}
    {%- endset -%}

    {%- set final_select_query = select_cte_sql ~ "\nSELECT * FROM final_cte" -%}

    {{ log("final select query is -> ", info=True) }}
    {{ log(final_select_query, info=True) }}

    {{ return(final_select_query) }}

{%- endmacro -%}

{# CRC32 and SHA2-224/384 are not available in BigQuery #}
{%- macro bigquery__DataMasking(
    relation_name,
    column_names,
    remaining_columns,
    masking_method,
    upper_char_substitute,
    lower_char_substitute,
    digit_char_substitute,
    other_char_substitute,
    sha2_bit_length,
    masked_column_add_method,
    prefix_suffix_opt,
    prefix_suffix_val,
    combined_hash_column_name
) -%}
    {{ log("Applying BigQuery Masking-specific column operations", info=True) }}
    {%- set masking_method = masking_method | lower -%}
    {%- if masked_column_add_method == "combinedHash_substitute" and masking_method != "hash" -%}
        {{ exceptions.raise_compiler_error("Combined hash is only available with the hash method. Choose in place or prefix/suffix.") }}
    {%- endif -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {% set remaining_columns_quoted = prophecy_basics.quote_column_list(remaining_columns) %}
    {%- set withColumn_clause = [] -%}

    {%- if masking_method == "mask" -%}
        {# Same semantics as Databricks mask(): "" -> default (X/x/n, other chars kept), "NULL" -> keep that category.
           Characters are classified once (single pass) so a substitute is never re-masked by a later category. #}
        {%- set char_cases = [] -%}
        {%- for pattern, substitute, default_sub in [
                ("[A-Z]", upper_char_substitute, "X"),
                ("[a-z]", lower_char_substitute, "x"),
                ("[0-9]", digit_char_substitute, "n"),
                ("[^A-Za-z0-9]", other_char_substitute, "")
            ] -%}
            {%- set sub = default_sub if substitute == "" else substitute -%}
            {%- if sub != "NULL" and sub != "" -%}
                {%- set sub_literal = "'" ~ (sub | replace("\\", "\\\\") | replace("'", "\\'")) ~ "'" -%}
                {%- do char_cases.append("WHEN REGEXP_CONTAINS(c, r'" ~ pattern ~ "') THEN " ~ sub_literal) -%}
            {%- endif -%}
        {%- endfor -%}
        {% for column in column_names %}
            {%- set quoted_column = prophecy_basics.quote_identifier(column) -%}
            {%- if char_cases | length == 0 -%}
                {%- set mask_expression = quoted_column -%}
            {%- else -%}
                {%- set mask_expression = "CASE WHEN " ~ quoted_column ~ " IS NULL THEN NULL ELSE ARRAY_TO_STRING(ARRAY(SELECT CASE " ~ char_cases | join(" ") ~ " ELSE c END FROM UNNEST(SPLIT(" ~ quoted_column ~ ", '')) AS c WITH OFFSET AS pos ORDER BY pos), '') END" -%}
            {%- endif -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append(mask_expression ~ " AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append(mask_expression ~ " AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append(mask_expression ~ " AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}

    {%- elif masking_method == "hash" and masked_column_add_method == "combinedHash_substitute" -%}
        {# hash returns an integer like Databricks hash() / Snowflake HASH(). TO_JSON_STRING(STRUCT(...)) keeps
           column boundaries and NULL vs '' distinct, like Databricks hash(a, b). #}
        {%- set quoted_columns = [] -%}
        {%- for column in column_names -%}
            {%- do quoted_columns.append(prophecy_basics.quote_identifier(column)) -%}
        {%- endfor -%}
        {%- do withColumn_clause.append("FARM_FINGERPRINT(TO_JSON_STRING(STRUCT(" ~ quoted_columns | join(", ") ~ "))) AS " ~ prophecy_basics.quote_identifier(combined_hash_column_name)) -%}

    {%- else -%}
        {# Per-column hash functions. CAST to STRING so non-string columns (INT64, DATE, NUMERIC, ...) are supported. #}
        {%- if masking_method == "hash" -%}
            {%- set hash_function = "FARM_FINGERPRINT" -%}
        {%- elif masking_method == "sha" -%}
            {%- set hash_function = "SHA1" -%}
        {%- elif masking_method == "md5" -%}
            {%- set hash_function = "MD5" -%}
        {%- elif masking_method == "sha2" -%}
            {%- if sha2_bit_length | string in ["0", "256"] -%}
                {%- set hash_function = "SHA256" -%}
            {%- elif sha2_bit_length | string == "512" -%}
                {%- set hash_function = "SHA512" -%}
            {%- else -%}
                {{ exceptions.raise_compiler_error("BigQuery only supports SHA2 with 256 or 512 bit length. sha2_bit_length=" ~ sha2_bit_length ~ " is not supported. Use 256 or 512.") }}
            {%- endif -%}
        {%- else -%}
            {{ exceptions.raise_compiler_error("Masking method '" ~ masking_method ~ "' is not supported in BigQuery. Supported methods: mask, hash, sha, sha2, md5.") }}
        {%- endif -%}
        {% for column in column_names %}
            {%- if masking_method == "hash" -%}
                {# INT64 result like Databricks hash(); TO_JSON_STRING accepts any type #}
                {%- set hash_expression = "FARM_FINGERPRINT(TO_JSON_STRING(" ~ prophecy_basics.quote_identifier(column) ~ "))" -%}
            {%- else -%}
                {%- set hash_expression = "TO_HEX(" ~ hash_function ~ "(CAST(" ~ prophecy_basics.quote_identifier(column) ~ " AS STRING)))" -%}
            {%- endif -%}
            {%- if masked_column_add_method == "inplace_substitute" -%}
                {%- do withColumn_clause.append(hash_expression ~ " AS " ~ prophecy_basics.quote_identifier(column)) -%}
            {%- elif prefix_suffix_opt == "Prefix" -%}
                {%- do withColumn_clause.append(hash_expression ~ " AS " ~ prophecy_basics.quote_identifier(prefix_suffix_val ~ column)) -%}
            {%- else -%}
                {%- do withColumn_clause.append(hash_expression ~ " AS " ~ prophecy_basics.quote_identifier(column ~ prefix_suffix_val)) -%}
            {%- endif -%}
        {% endfor %}
    {%- endif -%}

    {%- set select_clause_sql = withColumn_clause | join(', ') -%}
    {%- set select_cte_sql -%}
        {%- if select_clause_sql == "" -%}
            WITH final_cte AS (
                SELECT *
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif (masked_column_add_method == "prefix_suffix_substitute") or (masking_method == "hash" and masked_column_add_method == "combinedHash_substitute") -%}
            WITH final_cte AS (
                SELECT *, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- elif remaining_columns_quoted == "" -%}
            WITH final_cte AS (
                SELECT {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- else -%}
            WITH final_cte AS (
                SELECT {{ remaining_columns_quoted }}, {{ select_clause_sql }}
                FROM {{ relation_list | join(', ') }}
            )
        {%- endif -%}
    {%- endset -%}
    {%- set final_select_query = select_cte_sql ~ "\nSELECT * FROM final_cte" -%}
    {{ log("final select query is -> ", info=True) }}
    {{ log(final_select_query, info=True) }}
    {{ return(final_select_query) }}
{%- endmacro -%}

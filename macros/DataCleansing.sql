{#
  DataCleansing Macro Gem
  =======================

  Cleans and standardizes your dataset: optionally remove rows where every field
  is empty, fill missing text and numbers, trim and fix whitespace, strip letters,
  punctuation, or digits where configured, change case, and substitute default
  dates or timestamps. Only the columns you list are transformed; the rest stay
  as-is.

  Parameters:
    - relation_name (list): Source relation(s).
    - schema (list): Column metadata with name and dataType (used for typing and column order).
    - modifyCase (string): For string columns — '' (no change), 'makeLowercase', 'makeUppercase', 'makeTitlecase'.
    - columnNames (list): Columns to transform; [] returns SELECT * FROM cleansed_data only.
    - replaceNullTextFields, replaceNullTextWith: COALESCE strings to replaceNullTextWith.
    - replaceNullForNumericFields, replaceNullNumericWith: COALESCE numeric types.
    - trimWhiteSpace, removeTabsLineBreaksAndDuplicateWhitespace, allWhiteSpace: string whitespace handling.
    - cleanLetters, cleanPunctuations, cleanNumbers: REGEXP_REPLACE-based string cleaning (string columns).
    - removeRowNullAllCols (bool): WHERE col IS NOT NULL OR ... for all schema columns.
    - replaceNullDateFields, replaceNullDateWith, replaceNullTimeFields, replaceNullTimeWith: date/timestamp COALESCE.

  Adapter Support:
    - default__ (Databricks/Spark-style backticks; REGEXP_REPLACE patterns as implemented)
    - snowflake__, duckdb__, bigquery__ (see respective implementations for type names and regex).

  Depends on schema parameter:
    Yes

  Macro Call Example (default__ — all parameters; adjust flags for your case):
    {{ prophecy_basics.DataCleansing(
        ['my_table'], schema, 'makeLowercase', ['email'],
        True, 'NA', False, 0,
        True, False, False, False, False, False, False,
        False, '1970-01-01', False, '1970-01-01 00:00:00'
    ) }}

  CTE Usage Example:
    Macro call (see "Macro Call Example" above):
      {{ prophecy_basics.DataCleansing(
          ['my_table'], schema, 'makeLowercase', ['email'],
          True, 'NA', False, 0,
          True, False, False, False, False, False, False,
          False, '1970-01-01', False, '1970-01-01 00:00:00'
      ) }}

    Resolved query (default__ — illustrative; schema has `id` and `email` (string); only `email` in columnNames; removeRowNullAllCols false):
      WITH cleansed_data AS (
          SELECT * FROM `my_table`
      )
      SELECT
          `id`,
          CAST(
              LOWER(
                  LTRIM(RTRIM(COALESCE(`email`, 'NA')))
              ) AS string
          ) AS `email`
      FROM cleansed_data
#}
{% macro DataCleansing(relation_name,
        schema,
        modifyCase,
        columnNames=[],
        replaceNullTextFields=False,
        replaceNullTextWith="NA",
        replaceNullForNumericFields=False,
        replaceNullNumericWith=0,
        trimWhiteSpace=False,
        removeTabsLineBreaksAndDuplicateWhitespace=False,
        allWhiteSpace=False,
        cleanLetters=False,
        cleanPunctuations=False,
        cleanNumbers=False,
        removeRowNullAllCols=False,
        replaceNullDateFields=False,
        replaceNullDateWith="1970-01-01",
        replaceNullTimeFields=False,
        replaceNullTimeWith="1970-01-01 00:00:00") -%}
    {{ return(adapter.dispatch('DataCleansing', 'prophecy_basics')(relation_name,
        schema,
        modifyCase,
        columnNames,
        replaceNullTextFields,
        replaceNullTextWith,
        replaceNullForNumericFields,
        replaceNullNumericWith,
        trimWhiteSpace,
        removeTabsLineBreaksAndDuplicateWhitespace,
        allWhiteSpace,
        cleanLetters,
        cleanPunctuations,
        cleanNumbers,
        removeRowNullAllCols,
        replaceNullDateFields,
        replaceNullDateWith,
        replaceNullTimeFields,
        replaceNullTimeWith)) }}
{% endmacro %}

{% macro default__DataCleansing(
        relation_name,
        schema,
        modifyCase,
        columnNames=[],
        replaceNullTextFields=False,
        replaceNullTextWith="NA",
        replaceNullForNumericFields=False,
        replaceNullNumericWith=0,
        trimWhiteSpace=False,
        removeTabsLineBreaksAndDuplicateWhitespace=False,
        allWhiteSpace=False,
        cleanLetters=False,
        cleanPunctuations=False,
        cleanNumbers=False,
        removeRowNullAllCols=False,
        replaceNullDateFields=False,
        replaceNullDateWith="1970-01-01",
        replaceNullTimeFields=False,
        replaceNullTimeWith="1970-01-01 00:00:00"
) %}

    {% set bt = "`" %}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {# ───────────── 1) Row-level filter CTE ───────────── #}
    {% set cleansed_cte %}
        WITH cleansed_data AS (
            SELECT *
            FROM {{ relation_list | join(', ') }}
            {% if removeRowNullAllCols %}
                WHERE
                {%- set conds = [] -%}
                {%- for c in schema -%}
                    {%- do conds.append(bt ~ c.name ~ bt ~ ' IS NOT NULL') -%}
                {%- endfor -%}
                {{ conds | join(' OR ') }}
            {% endif %}
        )
    {% endset %}

    {# Early return when no columns requested #}
    {% if columnNames | length == 0 %}
        {{ return(cleansed_cte ~ '\nSELECT * FROM cleansed_data') }}
    {% endif %}

    {# ───────────── 2) Helpers ───────────── #}
    {% set numeric_types = [
        "bigint","decimal","double","float",
        "integer","smallint","tinyint"
    ] %}

    {# Map: lowercased column name -> lowercased data type; and lowercased name -> actual name #}
    {% set col_type_map = {} %}
    {% set col_name_map = {} %}
    {% for c in schema %}
        {% do col_type_map.update({ c.name | lower: c.dataType | lower }) %}
        {% do col_name_map.update({ c.name | lower: c.name }) %}
    {% endfor %}

    {# ───────────── 3) Build per-column override expressions ───────────── #}
    {% set override_map = {} %}

    {% set escaped_null_text = (replaceNullTextWith | string).replace('\\', '\\\\').replace("'", "\\'") %}
    {% set escaped_null_date = (replaceNullDateWith | string).replace('\\', '\\\\').replace("'", "\\'") %}
    {% set escaped_null_time = (replaceNullTimeWith | string).replace('\\', '\\\\').replace("'", "\\'") %}

    {% for col_name in columnNames %}
        {% set lookup_key = col_name | lower %}
        {% set actual_name = col_name_map.get(lookup_key, col_name) %}
        {% set dtype = col_type_map.get(lookup_key) %}
        {% set base_type = (dtype or '').split('(')[0] | trim %}
        {% set col_expr = bt ~ actual_name ~ bt %}

        {# numeric null replacement #}
        {% if base_type in numeric_types and replaceNullForNumericFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ (replaceNullNumericWith | string) ~ ")" %}
        {% endif %}

        {# string rules #}
        {% if base_type == "string" %}
            {% if replaceNullTextFields %}
                {% set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ escaped_null_text ~ "')" %}
            {% endif %}
            {% if trimWhiteSpace %}
                {% set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" %}
            {% endif %}
            {% if removeTabsLineBreaksAndDuplicateWhitespace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', ' ')" %}
            {% endif %}
            {% if allWhiteSpace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', '')" %}
            {% endif %}
            {% if cleanLetters %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[A-Za-z]+', '')" %}
            {% endif %}
            {% if cleanPunctuations %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[^a-zA-Z0-9\\\\s]', '')" %}
            {% endif %}
            {% if cleanNumbers %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\d+', '')" %}
            {% endif %}

            {% if modifyCase == 'makeLowercase' %}
                {% set col_expr = "LOWER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeUppercase' %}
                {% set col_expr = "UPPER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeTitlecase' %}
                {% set col_expr = "INITCAP(" ~ col_expr ~ ")" %}
            {% endif %}
        {% endif %}

        {# date / timestamp null replacement #}
        {% if base_type == 'date' and replaceNullDateFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ escaped_null_date ~ "')" %}
        {% endif %}
        {% if base_type == 'timestamp' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", TIMESTAMP '" ~ escaped_null_time ~ "')" %}
        {% endif %}

        {# final cast back to original dtype; store override #}
        {% set final_expr = "CAST(" ~ col_expr ~ " AS " ~ dtype ~ ")" %}
        {% do override_map.update({ (col_name | upper): final_expr }) %}
    {% endfor %}

    {# ───────────── 4) Keep original order, apply overrides ───────────── #}
    {% set output_columns = [] %}
    {% for c in schema %}
        {% set key = c.name | replace('`','') | replace('"','') | upper %}
        {% if key in override_map %}
            {% do output_columns.append( override_map[key] ~ ' AS ' ~ bt ~ c.name ~ bt ) %}
        {% else %}
            {% do output_columns.append( bt ~ c.name ~ bt ) %}
        {% endif %}
    {% endfor %}

    {% set final_select %}
        SELECT {{ output_columns | join(', ') }} FROM cleansed_data
    {% endset %}

    {{ return(cleansed_cte ~ '\n' ~ final_select) }}

{% endmacro %}

{% macro snowflake__DataCleansing(
        relation_name,
        schema,
        modifyCase,
        columnNames=[],
        replaceNullTextFields=False,
        replaceNullTextWith="NA",
        replaceNullForNumericFields=False,
        replaceNullNumericWith=0,
        trimWhiteSpace=False,
        removeTabsLineBreaksAndDuplicateWhitespace=False,
        allWhiteSpace=False,
        cleanLetters=False,
        cleanPunctuations=False,
        cleanNumbers=False,
        removeRowNullAllCols=False,
        replaceNullDateFields=False,
        replaceNullDateWith="1970-01-01",
        replaceNullTimeFields=False,
        replaceNullTimeWith="1970-01-01 00:00:00"
) %}

    {{ log("Applying dataset-specific cleansing operations", info=True) }}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {# ───────────── 1) Row-level filter CTE ───────────── #}
    {%- if removeRowNullAllCols -%}
        {{ log("Removing rows where all columns are null", info=True) }}
        {%- set where_clause = [] -%}
        {%- for col in schema -%}
            {%- do where_clause.append('"' ~ col['name'] ~ '"' ~ ' IS NOT NULL') -%}
        {%- endfor -%}
        {%- set where_clause_sql = where_clause | join(' OR ') -%}

        {%- set cleansed_cte -%}
            WITH cleansed_data AS (
                SELECT *
                FROM {{ relation_list | join(', ') }}
                WHERE {{ where_clause_sql }}
            )
        {%- endset -%}

    {%- else  -%}
        {{ log("Returning all columns since dataset-specific cleansing operations are not specified", info=True) }}
        {%- set cleansed_cte -%}
            WITH cleansed_data AS (
                SELECT *
                FROM {{ relation_list | join(', ') }}
            )
        {%- endset -%}
    {%- endif -%}

    {{ log("Applying column-specific cleansing operations", info=True) }}
    {# Check if columnNames is not empty #}
    {%- if columnNames | length > 0 -%}
        {%- set columns_to_select = [] -%}
        {%- set col_type_map = {} -%}
        {%- set col_name_map = {} -%}
        {%- for col in schema -%}
            {%- set col_type_map = col_type_map.update({ col.name | lower: col.dataType | lower }) -%}
            {%- set col_name_map = col_name_map.update({ col.name | lower: col.name }) -%}
        {%- endfor -%}
        {%- set numeric_types = ["number", "float"] -%}

        {%- set escaped_null_text = (replaceNullTextWith | string).replace('\\', '\\\\').replace("'", "\\'") -%}
        {%- set escaped_null_date = (replaceNullDateWith | string).replace('\\', '\\\\').replace("'", "\\'") -%}
        {%- set escaped_null_time = (replaceNullTimeWith | string).replace('\\', '\\\\').replace("'", "\\'") -%}

        {{ log(col_type_map, info = True) }}
        {%- for col_name in columnNames -%}
            {%- set lookup_key = col_name | lower -%}
            {%- set actual_name = col_name_map.get(lookup_key, col_name) -%}
            {%- set col_expr = '"' ~ actual_name ~ '"' -%}
            {%- set dtype = col_type_map.get(lookup_key) -%}
            {%- set base_type = (dtype or '').split('(')[0] | trim -%}

            {%- if base_type in numeric_types -%}
                {%- if replaceNullForNumericFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ replaceNullNumericWith | string ~ ")" -%}
                {%- endif -%}
            {%- endif -%}

            {%- if base_type == "string" -%}

                {%- if replaceNullTextFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ escaped_null_text ~ "')" -%}
                {%- endif -%}

                {%- if trimWhiteSpace -%}
                    {%- set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" -%}
                {%- endif -%}

                {%- if removeTabsLineBreaksAndDuplicateWhitespace -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', ' ')" -%}
                {%- endif -%}

                {%- if allWhiteSpace -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', '')" -%}
                {%- endif -%}

                {%- if cleanLetters -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[A-Za-z]+', '')" -%}
                {%- endif -%}

                {%- if cleanPunctuations -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[^a-zA-Z0-9\\\\s]', '')" -%}
                {%- endif -%}

                {%- if cleanNumbers -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\d+', '')" -%}
                {%- endif -%}

                {%- if modifyCase == "makeLowercase" -%}
                    {%- set col_expr = "LOWER(" ~ col_expr ~ ")" -%}
                {%- endif -%}

                {%- if modifyCase == "makeUppercase" -%}
                    {%- set col_expr = "UPPER(" ~ col_expr ~ ")" -%}
                {%- endif -%}

                {%- if modifyCase == "makeTitlecase" -%}
                    {%- set col_expr = "INITCAP(" ~ col_expr ~ ")" -%}
                {%- endif -%}

            {%- endif -%}

            {%- if base_type == "date" -%}
                {%- if replaceNullDateFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ escaped_null_date ~ "')" -%}
                {%- endif -%}
            {%- endif -%}

            {%- if base_type == "timestamp" -%}
                {%- if replaceNullTimeFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", TIMESTAMP '" ~ escaped_null_time ~ "')" -%}
                {%- endif -%}
            {%- endif -%}

            {{ log("Appending transformed column expression", info=True) }}
            {%- set col_expr = col_expr ~ "::" ~ dtype -%}
            {%- do columns_to_select.append(col_expr ~ ' AS ' ~ '"' ~ actual_name ~ '"') -%}
        {%- endfor -%}

        {# Get the schema of cleansed data #}
        {%- set output_columns = [] -%}
        {%- for col_name_val in schema -%}
            {% set flag_dict = {"flag": false} %}
            {%- for expr in columns_to_select -%}
                {# Split on 'AS' to get the alias; assumes expression contains "AS" #}
                {%- set parts = expr.split(' AS "') -%}
                {%- set alias = parts[-1] | trim | replace('"', '') | upper -%}

                {%- if col_name_val['name'] | trim | replace('"', '') | upper == alias -%}
                    {%- do output_columns.append(expr) -%}
                    {% do flag_dict.update({"flag": true}) %}
                    {%- break -%}
                {%- endif -%}
            {%- endfor -%}

            {%- if flag_dict.flag == false -%}
                {%- do output_columns.append('"' ~ col_name_val['name'] ~ '"') -%}
            {%- endif -%}
        {%- endfor -%}
        {{ log("Columns after expression evaluation:" ~ output_columns, info=True) }}

        {# Now, all_columns contains the original names with any overrides applied #}
        {%- set final_output_columns = output_columns | unique | join(', ') -%}
        {{ log("Final Output Columns: " ~ final_output_columns, info=True) }}

        {%- set final_select -%}
            {%- if columns_to_select -%}
                SELECT {{ final_output_columns }} FROM cleansed_data
            {%- else -%}
                SELECT * FROM cleansed_data
            {%- endif -%}
        {%- endset -%}

    {%- else -%}
        {%- set final_select -%}
            SELECT * FROM cleansed_data
        {%- endset -%}
    {%- endif -%}

    {%- set final_query = cleansed_cte ~ "\n" ~ final_select -%}
    {{ return(final_query) }}

{%- endmacro -%}

{% macro duckdb__DataCleansing(
        relation_name,
        schema,
        modifyCase,
        columnNames=[],
        replaceNullTextFields=False,
        replaceNullTextWith="NA",
        replaceNullForNumericFields=False,
        replaceNullNumericWith=0,
        trimWhiteSpace=False,
        removeTabsLineBreaksAndDuplicateWhitespace=False,
        allWhiteSpace=False,
        cleanLetters=False,
        cleanPunctuations=False,
        cleanNumbers=False,
        removeRowNullAllCols=False,
        replaceNullDateFields=False,
        replaceNullDateWith="1970-01-01",
        replaceNullTimeFields=False,
        replaceNullTimeWith="1970-01-01 00:00:00"
) %}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {# ───────────── 1) Row-level filter CTE ───────────── #}
    {% set cleansed_cte %}
        WITH cleansed_data AS (
            SELECT *
            FROM {{ relation_list | join(', ') }}
            {% if removeRowNullAllCols %}
                WHERE
                {%- set conds = [] -%}
                {%- for c in schema -%}
                    {%- do conds.append(prophecy_basics.quote_identifier(c.name) ~ ' IS NOT NULL') -%}
                {%- endfor -%}
                {{ conds | join(' OR ') }}
            {% endif %}
        )
    {% endset %}

    {# Early return when no columns requested #}
    {% if columnNames | length == 0 %}
        {{ return(cleansed_cte ~ '\nSELECT * FROM cleansed_data') }}
    {% endif %}

    {# ───────────── 2) Helpers ───────────── #}
    {% set numeric_types = [
        "bigint","decimal","double","float",
        "integer","smallint","tinyint"
    ] %}

    {# Map: lowercased column name -> lowercased data type; and lowercased name -> actual name #}
    {% set col_type_map = {} %}
    {% set col_name_map = {} %}
    {% for c in schema %}
        {% do col_type_map.update({ c.name | lower: c.dataType | lower }) %}
        {% do col_name_map.update({ c.name | lower: c.name }) %}
    {% endfor %}

    {# ───────────── 3) Build per-column override expressions ───────────── #}
    {% set override_map = {} %}

    {% set escaped_null_text = (replaceNullTextWith | string).replace("'", "''") %}
    {% set escaped_null_date = (replaceNullDateWith | string).replace("'", "''") %}
    {% set escaped_null_time = (replaceNullTimeWith | string).replace("'", "''") %}

    {% for col_name in columnNames %}
        {% set lookup_key = col_name | lower %}
        {% set actual_name = col_name_map.get(lookup_key, col_name) %}
        {% set dtype = col_type_map.get(lookup_key) %}
        {% set base_type = (dtype or '').split('(')[0] | trim %}
        {% set col_expr = prophecy_basics.quote_identifier(actual_name) %}

        {# numeric null replacement #}
        {% if base_type in numeric_types and replaceNullForNumericFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ (replaceNullNumericWith | string) ~ ")" %}
        {% endif %}

        {# string rules #}
        {% if base_type == "string" %}
            {% if replaceNullTextFields %}
                {% set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ escaped_null_text ~ "')" %}
            {% endif %}
            {% if trimWhiteSpace %}
                {% set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" %}
            {% endif %}
            {% if removeTabsLineBreaksAndDuplicateWhitespace %}
                -- Collapse multiple whitespaces/tabs/newlines into a single space
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[[:space:]]+', ' ', 'g')" %}
            {% endif %}
            {% if allWhiteSpace %}
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[[:space:]]', '', 'g')" %}
            {% endif %}
            {% if cleanLetters %}
                -- Remove ALL letters (a-z, A-Z)
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[A-Za-z]', '', 'g')" %}
            {% endif %}
            {% if cleanPunctuations %}
                -- Remove punctuation: keep only letters, numbers, and spaces
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[^A-Za-z0-9[:space:]]', '', 'g')" %}
            {% endif %}
            {% if cleanNumbers %}
                -- Remove ALL digits
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[0-9]', '', 'g')" %}
            {% endif %}

            {% if modifyCase == 'makeLowercase' %}
                {% set col_expr = "LOWER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeUppercase' %}
                {% set col_expr = "UPPER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == "makeTitlecase" %}
                {% set col_expr = "array_to_string([upper(substr(w, 1, 1)) || substr(w, 2) for w in regexp_split_to_array(LOWER(" ~ col_expr ~ "), '[[:space:]]+')], ' ')" %}
            {% endif %}
        {% endif %}

        {# date / timestamp null replacement #}
        {% if base_type == 'date' and replaceNullDateFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ escaped_null_date ~ "')" %}
        {% endif %}
        {% if base_type == 'timestamp' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", CAST('" ~ escaped_null_time ~ "' AS TIMESTAMP))" %}
        {% endif %}

        {# final cast back to original dtype; store override #}
        {% set final_expr = "CAST(" ~ col_expr ~ " AS " ~ dtype ~ ")" %}
        {% do override_map.update({ (col_name | upper): final_expr }) %}
    {% endfor %}

    {# ───────────── 4) Keep original order, apply overrides ───────────── #}
    {% set output_columns = [] %}
    {% for c in schema %}
        {% set key = c.name | replace('`','') | replace('"','') | upper %}
        {% if key in override_map %}
            {% do output_columns.append( override_map[key] ~ ' AS ' ~ prophecy_basics.quote_identifier(c.name) ) %}
        {% else %}
            {% do output_columns.append( prophecy_basics.quote_identifier(c.name) ) %}
        {% endif %}
    {% endfor %}

    {% set final_select %}
        SELECT {{ output_columns | join(', ') }} FROM cleansed_data
    {% endset %}

    {{ return(cleansed_cte ~ '\n' ~ final_select) }}

{% endmacro %}

{% macro bigquery__DataCleansing(
        relation_name,
        schema,
        modifyCase,
        columnNames=[],
        replaceNullTextFields=False,
        replaceNullTextWith="NA",
        replaceNullForNumericFields=False,
        replaceNullNumericWith=0,
        trimWhiteSpace=False,
        removeTabsLineBreaksAndDuplicateWhitespace=False,
        allWhiteSpace=False,
        cleanLetters=False,
        cleanPunctuations=False,
        cleanNumbers=False,
        removeRowNullAllCols=False,
        replaceNullDateFields=False,
        replaceNullDateWith="1970-01-01",
        replaceNullTimeFields=False,
        replaceNullTimeWith="1970-01-01 00:00:00"
) %}

    {% set bt = "`" %}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {# ───────────── 1) Row-level filter CTE ───────────── #}
    {% set cleansed_cte %}
        WITH cleansed_data AS (
            SELECT *
            FROM {{ relation_list | join(', ') }}
            {% if removeRowNullAllCols %}
                WHERE
                {%- set conds = [] -%}
                {%- for c in schema -%}
                    {%- do conds.append(bt ~ c.name ~ bt ~ ' IS NOT NULL') -%}
                {%- endfor -%}
                {{ conds | join(' OR ') }}
            {% endif %}
        )
    {% endset %}

    {# Early return when no columns requested #}
    {% if columnNames | length == 0 %}
        {{ return(cleansed_cte ~ '\nSELECT * FROM cleansed_data') }}
    {% endif %}

    {# ───────────── 2) Helpers ───────────── #}
    {% set numeric_types = [
        "int64","int","smallint","integer","bigint","tinyint","byteint",
        "numeric","decimal","bignumeric","bigdecimal","float64","float"
    ] %}

    {# Map: lowercased column name -> lowercased data type; and lowercased name -> actual name #}
    {% set col_type_map = {} %}
    {% set col_name_map = {} %}
    {% for c in schema %}
        {% do col_type_map.update({ c.name | lower: c.dataType | lower }) %}
        {% do col_name_map.update({ c.name | lower: c.name }) %}
    {% endfor %}

    {# ───────────── 3) Build per-column override expressions ───────────── #}
    {% set override_map = {} %}

    {% set escaped_null_text = (replaceNullTextWith | string).replace('\\', '\\\\').replace("'", "\\'") %}
    {% set escaped_null_date = (replaceNullDateWith | string).replace('\\', '\\\\').replace("'", "\\'") %}
    {% set escaped_null_time = (replaceNullTimeWith | string).replace('\\', '\\\\').replace("'", "\\'") %}

    {% for col_name in columnNames %}
        {% set lookup_key = col_name | lower %}
        {% set actual_name = col_name_map.get(lookup_key, col_name) %}
        {% set dtype = col_type_map.get(lookup_key) %}
        {% set base_type = (dtype or '').split('(')[0] | trim %}
        {% set col_expr = bt ~ actual_name ~ bt %}

        {# numeric null replacement #}
        {% if base_type in numeric_types and replaceNullForNumericFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ (replaceNullNumericWith | string) ~ ")" %}
        {% endif %}

        {# string rules #}
        {% if base_type == "string" %}
            {% if replaceNullTextFields %}
                {% set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ escaped_null_text ~ "')" %}
            {% endif %}
            {% if trimWhiteSpace %}
                {% set col_expr = "TRIM(" ~ col_expr ~ ")" %}
            {% endif %}
            {% if removeTabsLineBreaksAndDuplicateWhitespace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'\\s+', ' ')" %}
            {% endif %}
            {% if allWhiteSpace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'\\s+', '')" %}
            {% endif %}
            {% if cleanLetters %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'[A-Za-z]+', '')" %}
            {% endif %}
            {% if cleanPunctuations %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'[^a-zA-Z0-9\\s]', '')" %}
            {% endif %}
            {% if cleanNumbers %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'\\d+', '')" %}
            {% endif %}

            {% if modifyCase == 'makeLowercase' %}
                {% set col_expr = "LOWER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeUppercase' %}
                {% set col_expr = "UPPER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeTitlecase' %}
                {% set col_expr = "INITCAP(" ~ col_expr ~ ")" %}
            {% endif %}
        {% endif %}

        {# date null replacement #}
        {% if base_type == 'date' and replaceNullDateFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ escaped_null_date ~ "')" %}
        {% endif %}

        {# timestamp / datetime null replacement #}
        {% if base_type == 'timestamp' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", TIMESTAMP '" ~ escaped_null_time ~ "')" %}
        {% endif %}
        {% if base_type == 'datetime' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATETIME '" ~ escaped_null_time ~ "')" %}
        {% endif %}

        {# BigQuery requires FLOAT64, not FLOAT #}
        {% set cast_type = "FLOAT64" if base_type == "float" else dtype %}
        {# final cast back to original dtype; store override #}
        {% set final_expr = "CAST(" ~ col_expr ~ " AS " ~ cast_type ~ ")" %}
        {% do override_map.update({ (col_name | upper): final_expr }) %}
    {% endfor %}

    {# ───────────── 4) Keep original order, apply overrides ───────────── #}
    {% set output_columns = [] %}
    {% for c in schema %}
        {% set key = c.name | replace('`','') | replace('"','') | upper %}
        {% if key in override_map %}
            {% do output_columns.append( override_map[key] ~ ' AS ' ~ bt ~ c.name ~ bt ) %}
        {% else %}
            {% do output_columns.append( bt ~ c.name ~ bt ) %}
        {% endif %}
    {% endfor %}

    {% set final_select %}
        SELECT {{ output_columns | join(', ') }} FROM cleansed_data
    {% endset %}

    {{ return(cleansed_cte ~ '\n' ~ final_select) }}

{% endmacro %}

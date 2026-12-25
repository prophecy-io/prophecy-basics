{#
  Regex Macro Gem
  ===============

  Uses a regular expression on one text column to replace content, pull out
  structured fields, split text into multiple new columns or extra rows, or add a
  yes/no match flag—so you can standardize messy strings without hand-written SQL
  for every edge case.

  Parameters:
    - relation_name (list): Source relation(s).
    - parseColumns: JSON string or list of {columnName, dataType, ...} for parse mode.
    - selectedColumnName: Column to run regex on.
    - regexExpression: Pattern (escaped via helpers).
    - outputMethod: 'replace' | 'parse' | 'tokenize' | 'match'.
    - caseInsensitive, allowBlankTokens, replacementText, copyUnmatchedText: replace/match behavior.
    - tokenizeOutputMethod: 'splitColumns' | 'splitRows' | other (numbered extract groups).
    - noOfColumns, extraColumnsHandling, outputRootName, matchColumnName, errorIfNotMatched: tokenize/match options.

  Adapter Support:
    - default__ (Spark regexp_*), snowflake__, bigquery__, duckdb__

  Depends on schema parameter:
    No

  Macro Call Examples (default__):
    {{ prophecy_basics.Regex(['t'], [], 'col', '^[0-9]+$', 'replace', True, False, '', False, 'splitColumns', 3, 'dropExtraWithoutWarning', 'tok', 'm', False) }}
    {{ prophecy_basics.Regex(['t'], parse_cols_json, 'text', '(\\d+)', 'parse', True, False, '', False, 'splitColumns', 3, 'dropExtraWithoutWarning', 'r', 'm', False) }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.Regex(['t'], [], 'col', '^[0-9]+$', 'replace', True, False, '', False, 'splitColumns', 3, 'dropExtraWithoutWarning', 'tok', 'm', False) }}

    Resolved query (default__ — replace mode; pattern escaped per helpers, shown here with (?i) for case-insensitive):
      select
          *,
          regexp_replace(`col`, '(?i)^[0-9]+$', '') as `col_replaced`
      from t
#}
{% macro Regex(relation_name,
    parseColumns,
    schema='',
    selectedColumnName='',
    regexExpression='',
    outputMethod='replace',
    caseInsensitive=true,
    allowBlankTokens=false,
    replacementText='',
    copyUnmatchedText=false,
    tokenizeOutputMethod='splitColumns',
    noOfColumns=3,
    extraColumnsHandling='dropExtraWithoutWarning',
    outputRootName='regex_col',
    matchColumnName='regex_match',
    errorIfNotMatched=false,
    replaceOutputSuffix='_replaced') -%}
    {{ return(adapter.dispatch('Regex', 'prophecy_basics')(relation_name,
    parseColumns,
    schema,
    selectedColumnName,
    regexExpression,
    outputMethod,
    caseInsensitive,
    allowBlankTokens,
    replacementText,
    copyUnmatchedText,
    tokenizeOutputMethod,
    noOfColumns,
    extraColumnsHandling,
    outputRootName,
    matchColumnName,
    errorIfNotMatched,
    replaceOutputSuffix)) }}
{% endmacro %}

{# ============================================ #}
{# DEFAULT (Spark/Databricks) Implementation   #}
{# ============================================ #}
{% macro default__Regex(
    relation_name,
    parseColumns,
    schema='',
    selectedColumnName='',
    regexExpression='',
    outputMethod='replace',
    caseInsensitive=true,
    allowBlankTokens=false,
    replacementText='',
    copyUnmatchedText=false,
    tokenizeOutputMethod='splitColumns',
    noOfColumns=3,
    extraColumnsHandling='dropExtraWithoutWarning',
    outputRootName='regex_col',
    matchColumnName='regex_match',
    errorIfNotMatched=false,
    replaceOutputSuffix='_replaced'
) %}

{# Input validation #}
{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{%- if not selectedColumnName or selectedColumnName == '' -%}
    {{ log("ERROR: selectedColumnName parameter is required and cannot be empty", info=True) }}
    select 'ERROR: selectedColumnName parameter is required' as error_message
{%- elif not regexExpression or regexExpression == '' -%}
    {{ log("ERROR: regexExpression parameter is required and cannot be empty", info=True) }}
    select 'ERROR: regexExpression parameter is required' as error_message
{%- elif not relation_list or relation_list == '' -%}
    {{ log("ERROR: relation_name parameter is required and cannot be empty", info=True) }}
    select 'ERROR: relation_name parameter is required' as error_message
{%- else -%}

{# Parse parseColumns if its a string #}
{%- if parseColumns is string -%}
    {%- set parsed_columns = fromjson(parseColumns) -%}
{%- else -%}
    {%- set parsed_columns = parseColumns -%}
{%- endif -%}

{%- set output_method_lower = outputMethod | lower -%}
{# Use helper macro for proper SQL string escaping #}
{%- set escaped_regex = prophecy_basics.escape_regex_pattern(regexExpression, escape_backslashes=true) -%}
{%- set regex_pattern = ('(?i)' if caseInsensitive else '') ~ escaped_regex -%}
{# For replacement text, escape SQL string literals #}
{%- set escaped_replacement = prophecy_basics.escape_sql_string(replacementText, escape_backslashes=true) -%}
{%- set source_table = relation_list | join(', ') -%}
{#- Spaces typed around an output name are not part of it. -#}
{%- set outputRootName = (outputRootName or '') | trim -%}
{%- set matchColumnName = (matchColumnName or '') | trim -%}
{%- set replaceOutputSuffix = (replaceOutputSuffix or '').rstrip() -%}
{%- set extra_handling_lower = extraColumnsHandling | lower -%}
{%- set quoted_selected = prophecy_basics.quote_identifier(selectedColumnName) -%}

{%- if output_method_lower == 'replace' -%}
    select
        *,
        {% if copyUnmatchedText %}
        case
            when {{ quoted_selected }} rlike '{{ regex_pattern }}' then
                regexp_replace({{ quoted_selected }}, '{{ regex_pattern }}', '{{ escaped_replacement }}')
            else {{ quoted_selected }}
        end as {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% else %}
        regexp_replace({{ quoted_selected }}, '{{ regex_pattern }}', '{{ escaped_replacement }}') as {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% endif %}
    from {{ source_table }}

{%- elif output_method_lower == 'parse' -%}
    {%- if parsed_columns and parsed_columns|length > 0 -%}
        select
            *
            {%- for config in parsed_columns -%}
                {%- if config and config.columnName -%}
                    {%- set col_name = config.columnName | trim -%}
                    {%- set col_type = config.dataType | default('string') -%}
                    {%- set group_index = loop.index -%}
            ,
            {%- if col_type|lower == 'string' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }})
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'int' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else cast(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) as int)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bigint' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else cast(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) as bigint)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'double' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else cast(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) as double)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bool' or col_type|lower == 'boolean' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else cast(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) as boolean)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'date' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else cast(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) as date)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'datetime' or col_type|lower == 'timestamp' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else cast(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) as timestamp)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- else %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }})
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- endif %}
                {%- endif -%}
            {%- endfor %}
        from {{ source_table }}
    {%- else -%}
        select 'ERROR: parseColumns array is empty after parsing' as error_message
    {%- endif -%}

{%- elif output_method_lower == 'tokenize' -%}
    {%- set tokenize_method_lower = tokenizeOutputMethod | lower -%}
    {%- if tokenize_method_lower == 'splitcolumns' -%}
        {# For tokenize/splitColumns, always use regexp_extract_all to get all matches #}
        {# This works regardless of whether the pattern has capturing groups #}
        {# For example, ([^,]+) will match all comma-separated values #}
        with extracted_array as (
            select
                *,
                regexp_extract_all({{ quoted_selected }}, '{{ regex_pattern }}') as regex_matches
            from {{ source_table }}
        )
        {%- if extra_handling_lower == 'dropextrawitherror' -%}
            {# Check for extra matches and raise error if found #}
            select
                * except (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                case
                    when size(regex_matches) > {{ noOfColumns }} then
                        cast(concat('ERROR: Found ', cast(size(regex_matches) as string), ' regex matches, but only ', cast({{ noOfColumns }} as string), ' columns expected') as string)
                    when size(regex_matches) = 0 then cast(null as string)
                    when size(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else cast(null as string) end
                    when regex_matches[{{ i - 1 }}] = '' then
                        case when {{ allowBlankTokens }} then '' else cast(null as string) end
                    else regex_matches[{{ i - 1 }}]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            from extracted_array
        {%- elif extra_handling_lower == 'saveallremainingtext' -%}
            {# Save all remaining text into last generated column #}
            select
                * except (regex_matches)
                {%- for i in range(1, noOfColumns) %},
                case
                    when size(regex_matches) = 0 then cast(null as string)
                    when size(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else cast(null as string) end
                    when regex_matches[{{ i - 1 }}] = '' then
                        case when {{ allowBlankTokens }} then '' else cast(null as string) end
                    else regex_matches[{{ i - 1 }}]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %},
                {# Last column: concatenate all matches from noOfColumns onwards #}
                case
                    when size(regex_matches) = 0 then cast(null as string)
                    when size(regex_matches) < {{ noOfColumns }} then
                        case
                            when regex_matches[{{ noOfColumns - 1 }}] = '' then
                                case when {{ allowBlankTokens }} then '' else cast(null as string) end
                            else regex_matches[{{ noOfColumns - 1 }}]
                        end
                    else
                        {# Concatenate remaining matches using array_join and slice #}
                        array_join(
                            slice(regex_matches, {{ noOfColumns }}, greatest(size(regex_matches) - {{ noOfColumns }} + 1, 0)),
                            ''
                        )
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ noOfColumns) }}
            from extracted_array
        {%- else -%}
            {# dropExtraWithoutWarning: drop extra columns silently #}
            select
                * except (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                case
                    when size(regex_matches) = 0 then cast(null as string)
                    when size(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else cast(null as string) end
                    when regex_matches[{{ i - 1 }}] = '' then
                        case when {{ allowBlankTokens }} then '' else cast(null as string) end
                    else regex_matches[{{ i - 1 }}]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            from extracted_array
        {%- endif -%}

    {%- elif tokenize_method_lower == 'splitrows' -%}
        with regex_matches as (
            select
                *,
                regexp_extract_all({{ quoted_selected }}, '{{ regex_pattern }}') as split_tokens
            from {{ source_table }}
        ),
        exploded_tokens as (
            select
                * except (split_tokens),
                explode(split_tokens) as token_value_new
            from regex_matches
        ),
        numbered_tokens as (
            select
                *,
                token_value_new,
                row_number() over (partition by {{ quoted_selected }} order by monotonically_increasing_id()) as token_position
            from exploded_tokens
        )
        select
            * except (token_value_new, token_position),
            token_value_new as {{ prophecy_basics.quote_identifier(outputRootName) }},
            token_position
        from numbered_tokens
        {% if not allowBlankTokens %}
        where token_value_new != '' and token_value_new is not null
        {% endif %}

    {%- else -%}
        select
            *,
            {% for i in range(1, noOfColumns + 1) %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ i }}) = '' then null
                else regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ i }})
            end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
            {%- if not loop.last -%},{%- endif -%}
            {% endfor %}
        from {{ source_table }}
    {%- endif -%}

{%- elif output_method_lower == 'match' -%}
    select
        *,
        case
            when {{ quoted_selected }} is null then 0
            when {{ quoted_selected }} rlike '{{ regex_pattern }}' then 1
            else 0
        end as {{ prophecy_basics.quote_identifier(matchColumnName) }}
    from {{ source_table }}
    {% if errorIfNotMatched %}
    where {{ quoted_selected }} rlike '{{ regex_pattern }}'
    {% endif %}

{%- else -%}
    select 'ERROR: Unknown outputMethod "{{ outputMethod }}"' as error_message

{%- endif -%}

{%- endif -%}

{% endmacro %}


{# ============================================ #}
{# SNOWFLAKE Implementation                    #}
{# ============================================ #}
{% macro snowflake__Regex(
    relation_name,
    parseColumns,
    schema='',
    selectedColumnName='',
    regexExpression='',
    outputMethod='replace',
    caseInsensitive=true,
    allowBlankTokens=false,
    replacementText='',
    copyUnmatchedText=false,
    tokenizeOutputMethod='splitColumns',
    noOfColumns=3,
    extraColumnsHandling='dropExtraWithoutWarning',
    outputRootName='regex_col',
    matchColumnName='regex_match',
    errorIfNotMatched=false,
    replaceOutputSuffix='_replaced'
) %}

{# Input validation #}
{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{%- if not selectedColumnName or selectedColumnName == '' -%}
    {{ log("ERROR: selectedColumnName parameter is required and cannot be empty", info=True) }}
    SELECT 'ERROR: selectedColumnName parameter is required' AS error_message
{%- elif not regexExpression or regexExpression == '' -%}
    {{ log("ERROR: regexExpression parameter is required and cannot be empty", info=True) }}
    SELECT 'ERROR: regexExpression parameter is required' AS error_message
{%- elif not relation_list or relation_list == '' -%}
    {{ log("ERROR: relation_name parameter is required and cannot be empty", info=True) }}
    SELECT 'ERROR: relation_name parameter is required' AS error_message
{%- else -%}

{# Parse parseColumns if its a string #}
{%- if parseColumns is string -%}
    {%- set parsed_columns = fromjson(parseColumns) -%}
{%- else -%}
    {%- set parsed_columns = parseColumns -%}
{%- endif -%}

{%- set output_method_lower = outputMethod | lower -%}
{%- set escaped_regex = prophecy_basics.escape_regex_pattern(regexExpression, escape_backslashes=true) -%}
{%- set regex_params = ('i' if caseInsensitive else 'c') -%}
{%- set escaped_replacement = prophecy_basics.escape_sql_string(replacementText, escape_backslashes=true) -%}
{%- set source_table = relation_list | join(', ') -%}
{%- set extra_handling_lower = extraColumnsHandling | lower -%}
{%- set quoted_selected = prophecy_basics.quote_identifier(selectedColumnName) -%}

{%- if output_method_lower == 'replace' -%}
    SELECT
        *,
        {% if copyUnmatchedText %}
        CASE
            WHEN REGEXP_LIKE({{ quoted_selected }}, '{{ escaped_regex }}', '{{ regex_params }}') THEN
                REGEXP_REPLACE({{ quoted_selected }}, '{{ escaped_regex }}', '{{ escaped_replacement }}', 1, 0, '{{ regex_params }}')
            ELSE {{ quoted_selected }}
        END AS {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% else %}
        REGEXP_REPLACE({{ quoted_selected }}, '{{ escaped_regex }}', '{{ escaped_replacement }}', 1, 0, '{{ regex_params }}') AS {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% endif %}
    FROM {{ source_table }}

{%- elif output_method_lower == 'parse' -%}
    {%- if parsed_columns and parsed_columns|length > 0 -%}
        SELECT
            *
            {%- for config in parsed_columns -%}
                {%- if config and config.columnName -%}
                    {%- set col_name = config.columnName -%}
                    {%- set col_type = config.dataType | default('string') -%}
                    {%- set group_index = loop.index -%}
            ,
            {%- if col_type|lower == 'string' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                ELSE REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }})
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'int' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                ELSE CAST(REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) AS INT)
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bigint' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                ELSE CAST(REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) AS BIGINT)
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'double' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                ELSE CAST(REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) AS DOUBLE)
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bool' or col_type|lower == 'boolean' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                ELSE CAST(REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) AS BOOLEAN)
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'date' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                ELSE CAST(REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) AS DATE)
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'datetime' or col_type|lower == 'timestamp' %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                ELSE CAST(REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) AS TIMESTAMP)
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- else %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) = '' THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }}) IS NULL THEN NULL
                ELSE REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ group_index }})
            END AS {{ prophecy_basics.quote_identifier(col_name) }}
            {%- endif %}
                {%- endif -%}
            {%- endfor %}
        FROM {{ source_table }}
    {%- else -%}
        SELECT 'ERROR: parseColumns array is empty after parsing' AS error_message
    {%- endif -%}

{%- elif output_method_lower == 'tokenize' -%}
    {%- set tokenize_method_lower = tokenizeOutputMethod | lower -%}
    {%- if tokenize_method_lower == 'splitcolumns' -%}
        WITH extracted_array AS (
            SELECT
                *,
                REGEXP_SUBSTR_ALL({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}') AS regex_matches
            FROM {{ source_table }}
        )
        {%- if extra_handling_lower == 'dropextrawitherror' -%}
            SELECT
                * EXCLUDE (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                CASE
                    WHEN ARRAY_SIZE(regex_matches) > {{ noOfColumns }} THEN
                        CAST('ERROR: Found ' || ARRAY_SIZE(regex_matches)::VARCHAR || ' regex matches, but only ' || {{ noOfColumns }}::VARCHAR || ' columns expected' AS VARCHAR)
                    WHEN ARRAY_SIZE(regex_matches) = 0 THEN CAST(NULL AS VARCHAR)
                    WHEN ARRAY_SIZE(regex_matches) < {{ i }} THEN
                        CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                    WHEN TRIM(COALESCE(regex_matches[{{ i - 1 }}]::VARCHAR, '')) = '' THEN
                        CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                    ELSE regex_matches[{{ i - 1 }}]::VARCHAR
                END AS {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            FROM extracted_array
        {%- elif extra_handling_lower == 'saveallremainingtext' -%}
            SELECT
                * EXCLUDE (regex_matches)
                {%- for i in range(1, noOfColumns) %},
                CASE
                    WHEN ARRAY_SIZE(regex_matches) = 0 THEN CAST(NULL AS VARCHAR)
                    WHEN ARRAY_SIZE(regex_matches) < {{ i }} THEN
                        CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                    WHEN TRIM(COALESCE(regex_matches[{{ i - 1 }}]::VARCHAR, '')) = '' THEN
                        CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                    ELSE regex_matches[{{ i - 1 }}]::VARCHAR
                END AS {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %},
                CASE
                    WHEN ARRAY_SIZE(regex_matches) = 0 THEN CAST(NULL AS VARCHAR)
                    WHEN ARRAY_SIZE(regex_matches) < {{ noOfColumns }} THEN
                        CASE
                            WHEN TRIM(COALESCE(regex_matches[{{ noOfColumns - 1 }}]::VARCHAR, '')) = '' THEN
                                CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                            ELSE regex_matches[{{ noOfColumns - 1 }}]::VARCHAR
                        END
                    ELSE ARRAY_TO_STRING(ARRAY_SLICE(regex_matches, {{ noOfColumns - 1 }}, ARRAY_SIZE(regex_matches)), '')
                END AS {{ prophecy_basics.quote_identifier(outputRootName ~ noOfColumns) }}
            FROM extracted_array
        {%- else -%}
            SELECT
                * EXCLUDE (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                CASE
                    WHEN ARRAY_SIZE(regex_matches) = 0 THEN CAST(NULL AS VARCHAR)
                    WHEN ARRAY_SIZE(regex_matches) < {{ i }} THEN
                        CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                    WHEN TRIM(COALESCE(regex_matches[{{ i - 1 }}]::VARCHAR, '')) = '' THEN
                        CASE WHEN {{ allowBlankTokens }} THEN '' ELSE CAST(NULL AS VARCHAR) END
                    ELSE regex_matches[{{ i - 1 }}]::VARCHAR
                END AS {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            FROM extracted_array
        {%- endif -%}

    {%- elif tokenize_method_lower == 'splitrows' -%}
        WITH regex_matches AS (
            SELECT
                *,
                {# Use REGEXP_SUBSTR_ALL without 'e' to match the entire pattern #}
                REGEXP_SUBSTR_ALL({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}') AS split_tokens
            FROM {{ source_table }}
        ),
        exploded_tokens AS (
            SELECT
                * EXCLUDE (split_tokens),
                f.value::VARCHAR AS token_value_new,
                f.index + 1 AS token_position
            FROM regex_matches,
            LATERAL FLATTEN(input => split_tokens) f
        )
        SELECT
            * EXCLUDE (token_value_new, token_position),
            token_value_new AS {{ prophecy_basics.quote_identifier(outputRootName) }},
            token_position
        FROM exploded_tokens
        {% if not allowBlankTokens %}
        WHERE TRIM(COALESCE(token_value_new, '')) != '' AND token_value_new IS NOT NULL
        {% endif %}

    {%- else -%}
        {# Default tokenize behavior - extract numbered groups #}
        SELECT
            *,
            {% for i in range(1, noOfColumns + 1) %}
            CASE
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ i }}) IS NULL THEN NULL
                WHEN REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ i }}) = '' THEN NULL
                ELSE REGEXP_SUBSTR({{ quoted_selected }}, '{{ escaped_regex }}', 1, 1, '{{ regex_params }}e', {{ i }})
            END AS {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
            {%- if not loop.last -%},{%- endif -%}
            {% endfor %}
        FROM {{ source_table }}
    {%- endif -%}

{%- elif output_method_lower == 'match' -%}
    SELECT
        *,
        CASE
            WHEN {{ quoted_selected }} IS NULL THEN 0
            WHEN REGEXP_LIKE({{ quoted_selected }}, '{{ escaped_regex }}', '{{ regex_params }}') THEN 1
            ELSE 0
        END AS {{ prophecy_basics.quote_identifier(matchColumnName) }}
    FROM {{ source_table }}
    {% if errorIfNotMatched %}
    WHERE REGEXP_LIKE({{ quoted_selected }}, '{{ escaped_regex }}', '{{ regex_params }}')
    {% endif %}

{%- else -%}
    SELECT 'ERROR: Unknown outputMethod "{{ outputMethod }}"' AS error_message

{%- endif -%}

{%- endif -%}

{% endmacro %}


{# ============================================ #}
{# BigQuery Implementation                    #}
{# ============================================ #}
{% macro bigquery__Regex(
    relation_name,
    parseColumns,
    schema='',
    selectedColumnName='',
    regexExpression='',
    outputMethod='replace',
    caseInsensitive=true,
    allowBlankTokens=false,
    replacementText='',
    copyUnmatchedText=false,
    tokenizeOutputMethod='splitColumns',
    noOfColumns=3,
    extraColumnsHandling='dropExtraWithoutWarning',
    outputRootName='regex_col',
    matchColumnName='regex_match',
    errorIfNotMatched=false,
    replaceOutputSuffix='_replaced'
) %}

{# Input validation #}
{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{%- if not selectedColumnName or selectedColumnName == '' -%}
    {{ log("ERROR: selectedColumnName parameter is required and cannot be empty", info=True) }}
    select 'ERROR: selectedColumnName parameter is required' as error_message
{%- elif not regexExpression or regexExpression == '' -%}
    {{ log("ERROR: regexExpression parameter is required and cannot be empty", info=True) }}
    select 'ERROR: regexExpression parameter is required' as error_message
{%- elif not relation_list or relation_list == '' -%}
    {{ log("ERROR: relation_name parameter is required and cannot be empty", info=True) }}
    select 'ERROR: relation_name parameter is required' as error_message
{%- else -%}

{# Parse parseColumns if its a string #}
{%- if parseColumns is string -%}
    {%- set parsed_columns = fromjson(parseColumns) -%}
{%- else -%}
    {%- set parsed_columns = parseColumns -%}
{%- endif -%}

{%- set output_method_lower = outputMethod | lower -%}
{# Use helper macro for proper SQL string escaping #}
{# BigQuery uses r'...' prefix which treats backslashes literally, so we should NOT escape backslashes #}
{%- set escaped_regex = prophecy_basics.escape_regex_pattern(regexExpression, escape_backslashes=false) -%}
{%- set regex_pattern = ('(?i)' if caseInsensitive else '') ~ escaped_regex -%}
{# For replacement text, escape SQL string literals (but not backslashes since we use regular string, not raw) #}
{%- set escaped_replacement = prophecy_basics.escape_sql_string(replacementText, escape_backslashes=false) -%}
{%- set source_table = relation_list | join(', ') -%}
{#- Spaces typed around an output name are not part of it. -#}
{%- set outputRootName = (outputRootName or '') | trim -%}
{%- set matchColumnName = (matchColumnName or '') | trim -%}
{%- set replaceOutputSuffix = (replaceOutputSuffix or '').rstrip() -%}
{%- set extra_handling_lower = extraColumnsHandling | lower -%}
{%- set quoted_selected = prophecy_basics.quote_identifier(selectedColumnName) -%}

{%- if output_method_lower == 'replace' -%}
    select
        *,
        {% if copyUnmatchedText %}
        case
            when REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then
                REGEXP_REPLACE({{ quoted_selected }}, r'{{ regex_pattern }}', '{{ escaped_replacement }}')
            else {{ quoted_selected }}
        end as {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% else %}
        REGEXP_REPLACE({{ quoted_selected }}, r'{{ regex_pattern }}', '{{ escaped_replacement }}') as {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% endif %}
    from {{ source_table }}

{%- elif output_method_lower == 'parse' -%}
    {# Parse method extracts each capturing group using REGEXP_EXTRACT #}
    {# Note: BigQuery REGEXP_EXTRACT only supports patterns with at most 1 capturing group #}
    {# Validation in the Python gem prevents multiple capturing groups for BigQuery #}
    {%- if parsed_columns and parsed_columns|length > 0 -%}
        select
            *
            {%- for config in parsed_columns -%}
                {%- if config and config.columnName -%}
                    {%- set col_name = config.columnName | trim -%}
                    {%- set col_type = config.dataType | default('string') -%}
                    {%- set group_index = loop.index -%}
                    {# Use the group individual rgxExpression as a single-capturing-group pattern #}
                    {%- set group_rgx = config.rgxExpression | default('') -%}
            ,
            {%- if col_type|lower == 'string' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'int' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else CAST(REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) AS INT64)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bigint' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else CAST(REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) AS INT64)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'double' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else CAST(REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) AS FLOAT64)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bool' or col_type|lower == 'boolean' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else CAST(REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) AS BOOL)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'date' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else CAST(REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) AS DATE)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'datetime' or col_type|lower == 'timestamp' %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else CAST(REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) AS TIMESTAMP)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- else %}
            case
                when not REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1) = '' then null
                else REGEXP_EXTRACT({{ quoted_selected }}, r'{{ group_rgx }}', 1)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- endif %}
                {%- endif -%}
            {%- endfor %}
        from {{ source_table }}
    {%- else -%}
        select 'ERROR: parseColumns array is empty after parsing' as error_message
    {%- endif -%}

{%- elif output_method_lower == 'tokenize' -%}
    {%- set tokenize_method_lower = tokenizeOutputMethod | lower -%}
    {%- if tokenize_method_lower == 'splitcolumns' -%}
        {# For tokenize/splitColumns: #}
        {# - If pattern has 1 capturing group: use REGEXP_EXTRACT_ALL to get all matches #}
        {# - If pattern has multiple capturing groups: REGEXP_EXTRACT_ALL will fail in BigQuery #}
        {# BigQuery REGEXP_EXTRACT_ALL only supports patterns with at most 1 capturing group #}
        {%- set extract_pattern = '(' ~ regex_pattern ~ ')' -%}
        with extracted_array as (
            select
                *,
                REGEXP_EXTRACT_ALL({{ quoted_selected }}, r'{{ extract_pattern }}') as regex_matches
            from {{ source_table }}
        )
        {%- if extra_handling_lower == 'saveallremainingtext' -%}
            {# Save all remaining matches into last generated column #}
            select
                * EXCEPT (regex_matches)
                {%- for i in range(1, noOfColumns) %},
                case
                    when ARRAY_LENGTH(regex_matches) = 0 then CAST(NULL AS STRING)
                    when ARRAY_LENGTH(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    when regex_matches[OFFSET({{ i - 1 }})] = '' then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    else regex_matches[OFFSET({{ i - 1 }})]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %},
                {# Last column: concatenate all matches from noOfColumns onwards #}
                case
                    when ARRAY_LENGTH(regex_matches) = 0 then CAST(NULL AS STRING)
                    when ARRAY_LENGTH(regex_matches) < {{ noOfColumns }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    when ARRAY_LENGTH(regex_matches) > {{ noOfColumns }} then
                        ARRAY_TO_STRING(ARRAY(SELECT regex_matches[OFFSET(i)] FROM UNNEST(GENERATE_ARRAY({{ noOfColumns }}, GREATEST({{ noOfColumns }}, ARRAY_LENGTH(regex_matches) - 1))) AS i), '')
                    when ARRAY_LENGTH(regex_matches) = {{ noOfColumns }} then
                        case
                            when regex_matches[OFFSET({{ noOfColumns - 1 }})] = '' then
                                case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                            else regex_matches[OFFSET({{ noOfColumns - 1 }})]
                        end
                    else CAST(NULL AS STRING)
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ noOfColumns) }}
            from extracted_array
        {%- elif extra_handling_lower == 'dropextrawitherror' -%}
            {# Check for extra matches and raise error if found #}
            select
                * EXCEPT (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                case
                    when ARRAY_LENGTH(regex_matches) > {{ noOfColumns }} then
                        CAST(CONCAT('ERROR: Found ', CAST(ARRAY_LENGTH(regex_matches) AS STRING), ' regex matches, but only ', CAST({{ noOfColumns }} AS STRING), ' columns expected') AS STRING)
                    when ARRAY_LENGTH(regex_matches) = 0 then CAST(NULL AS STRING)
                    when ARRAY_LENGTH(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    when regex_matches[OFFSET({{ i - 1 }})] = '' then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    else regex_matches[OFFSET({{ i - 1 }})]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            from extracted_array
        {%- else -%}
            {# dropExtraWithoutWarning: drop extra matches silently #}
            select
                * EXCEPT (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                case
                    when ARRAY_LENGTH(regex_matches) = 0 then CAST(NULL AS STRING)
                    when ARRAY_LENGTH(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    when regex_matches[OFFSET({{ i - 1 }})] = '' then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS STRING) end
                    else regex_matches[OFFSET({{ i - 1 }})]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            from extracted_array
        {%- endif -%}

    {%- elif tokenize_method_lower == 'splitrows' -%}
        {%- set extract_pattern = '(' ~ regex_pattern ~ ')' -%}
        with regex_matches as (
            select
                *,
                REGEXP_EXTRACT_ALL({{ quoted_selected }}, r'{{ extract_pattern }}') as split_tokens
            from {{ source_table }}
        ),
        exploded_tokens as (
            select
                regex_matches.* EXCEPT (split_tokens),
                token_value_new
            from regex_matches,
            UNNEST(split_tokens) as token_value_new
        ),
        numbered_tokens as (
            select
                exploded_tokens.*,
                ROW_NUMBER() OVER (PARTITION BY {{ quoted_selected }} ORDER BY (SELECT NULL)) as token_position
            from exploded_tokens
        )
        select
            numbered_tokens.* EXCEPT (token_value_new, token_position),
            numbered_tokens.token_value_new as {{ prophecy_basics.quote_identifier(outputRootName) }},
            numbered_tokens.token_position
        from numbered_tokens
        {% if not allowBlankTokens %}
        where numbered_tokens.token_value_new != '' and numbered_tokens.token_value_new is not null
        {% endif %}

    {%- else -%}
        select
            *,
            {% for i in range(1, noOfColumns + 1) %}
            case
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ regex_pattern }}', 0) = '' then null
                when REGEXP_EXTRACT({{ quoted_selected }}, r'{{ regex_pattern }}', {{ i }}) = '' then null
                else REGEXP_EXTRACT({{ quoted_selected }}, r'{{ regex_pattern }}', {{ i }})
            end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
            {%- if not loop.last -%},{%- endif -%}
            {% endfor %}
        from {{ source_table }}
    {%- endif -%}

{%- elif output_method_lower == 'match' -%}
    select
        *,
        case
            when {{ quoted_selected }} is null then 0
            when REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}') then 1
            else 0
        end as {{ prophecy_basics.quote_identifier(matchColumnName) }}
    from {{ source_table }}
    {% if errorIfNotMatched %}
    where REGEXP_CONTAINS({{ quoted_selected }}, r'{{ regex_pattern }}')
    {% endif %}

{%- else -%}
    select 'ERROR: Unknown outputMethod "{{ outputMethod }}"' as error_message

{%- endif -%}

{%- endif -%}

{% endmacro %}

{# ============================================ #}
{# DUCKDB Implementation                       #}
{# ============================================ #}
{% macro duckdb__Regex(
    relation_name,
    parseColumns,
    schema='',
    selectedColumnName='',
    regexExpression='',
    outputMethod='replace',
    caseInsensitive=true,
    allowBlankTokens=false,
    replacementText='',
    copyUnmatchedText=false,
    tokenizeOutputMethod='splitColumns',
    noOfColumns=3,
    extraColumnsHandling='dropExtraWithoutWarning',
    outputRootName='regex_col',
    matchColumnName='regex_match',
    errorIfNotMatched=false,
    replaceOutputSuffix='_replaced'
) %}

{# Input validation #}
{% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
{%- if not selectedColumnName or selectedColumnName == '' -%}
    {{ log("ERROR: selectedColumnName parameter is required and cannot be empty", info=True) }}
    select 'ERROR: selectedColumnName parameter is required' as error_message
{%- elif not regexExpression or regexExpression == '' -%}
    {{ log("ERROR: regexExpression parameter is required and cannot be empty", info=True) }}
    select 'ERROR: regexExpression parameter is required' as error_message
{%- elif not relation_list or relation_list == '' -%}
    {{ log("ERROR: relation_name parameter is required and cannot be empty", info=True) }}
    select 'ERROR: relation_name parameter is required' as error_message
{%- else -%}

{# Parse parseColumns if its a string #}
{%- if parseColumns is string -%}
    {%- set parsed_columns = fromjson(parseColumns) -%}
{%- else -%}
    {%- set parsed_columns = parseColumns -%}
{%- endif -%}

{%- set output_method_lower = outputMethod | lower -%}
{# Use helper macro for proper SQL string escaping #}
{%- set escaped_regex = prophecy_basics.escape_regex_pattern(regexExpression) -%}
{%- set regex_pattern = ('(?i)' if caseInsensitive else '') ~ escaped_regex -%}
{# For replacement text, escape SQL string literals #}
{%- set escaped_replacement = prophecy_basics.escape_sql_string(replacementText, escape_backslashes=false) -%}
{%- set source_table = relation_list | join(', ') -%}
{%- set extra_handling_lower = extraColumnsHandling | lower -%}
{%- set quoted_selected = prophecy_basics.quote_identifier(selectedColumnName) -%}

{%- if output_method_lower == 'replace' -%}
    select
        *,
        {% if copyUnmatchedText %}
        case
            when REGEXP_MATCHES({{ quoted_selected }}, '{{ regex_pattern }}') then
                regexp_replace({{ quoted_selected }}, '{{ regex_pattern }}', '{{ escaped_replacement }}')
            else {{ quoted_selected }}
        end as {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% else %}
        regexp_replace({{ quoted_selected }}, '{{ regex_pattern }}', '{{ escaped_replacement }}') as {{ prophecy_basics.quote_identifier(selectedColumnName ~ (replaceOutputSuffix if replaceOutputSuffix else '_replaced')) }}
        {% endif %}
    from {{ source_table }}

{%- elif output_method_lower == 'parse' -%}
    {%- if parsed_columns and parsed_columns|length > 0 -%}
        select
            *
            {%- for config in parsed_columns -%}
                {%- if config and config.columnName -%}
                    {%- set col_name = config.columnName -%}
                    {%- set col_type = config.dataType | default('string') -%}
                    {%- set group_index = loop.index -%}
            ,
            {%- if col_type|lower == 'string' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }})
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'int' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else CAST(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) AS INTEGER)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bigint' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else CAST(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) AS BIGINT)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'double' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else CAST(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) AS DOUBLE)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'bool' or col_type|lower == 'boolean' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else CAST(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) AS BOOLEAN)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'date' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else CAST(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) AS DATE)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- elif col_type|lower == 'datetime' or col_type|lower == 'timestamp' %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else CAST(regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) AS TIMESTAMP)
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- else %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) is null then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }}) = '' then null
                else regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ group_index }})
            end as {{ prophecy_basics.quote_identifier(col_name) }}
            {%- endif %}
                {%- endif -%}
            {%- endfor %}
        from {{ source_table }}
    {%- else -%}
        select 'ERROR: parseColumns array is empty after parsing' as error_message
    {%- endif -%}

{%- elif output_method_lower == 'tokenize' -%}
    {%- set tokenize_method_lower = tokenizeOutputMethod | lower -%}
    {%- if tokenize_method_lower == 'splitcolumns' -%}
        {# For tokenize/splitColumns, always use regexp_extract_all to get all matches #}
        with extracted_array as (
            select
                *,
                regexp_extract_all({{ quoted_selected }}, '{{ regex_pattern }}') as regex_matches
            from {{ source_table }}
        )
        {%- if extra_handling_lower == 'dropextrawitherror' -%}
            {# Check for extra matches and raise error if found #}
            select
                * EXCLUDE (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                case
                    when array_length(regex_matches) > {{ noOfColumns }} then
                        CAST(CONCAT('ERROR: Found ', CAST(array_length(regex_matches) AS VARCHAR), ' regex matches, but only ', CAST({{ noOfColumns }} AS VARCHAR), ' columns expected') AS VARCHAR)
                    when array_length(regex_matches) = 0 then CAST(NULL AS VARCHAR)
                    when array_length(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                    when regex_matches[{{ i }}] = '' then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                    else regex_matches[{{ i }}]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            from extracted_array
        {%- elif extra_handling_lower == 'saveallremainingtext' -%}
            {# Save all remaining text into last generated column #}
            select
                * EXCLUDE (regex_matches)
                {%- for i in range(1, noOfColumns) %},
                case
                    when array_length(regex_matches) = 0 then CAST(NULL AS VARCHAR)
                    when array_length(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                    when regex_matches[{{ i }}] = '' then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                    else regex_matches[{{ i }}]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %},
                {# Last column: concatenate all matches from noOfColumns onwards #}
                case
                    when array_length(regex_matches) = 0 then CAST(NULL AS VARCHAR)
                    when array_length(regex_matches) < {{ noOfColumns }} then
                        case
                            when regex_matches[{{ noOfColumns }}] = '' then
                                case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                            else regex_matches[{{ noOfColumns }}]
                        end
                    else
                        {# Concatenate remaining matches using array_to_string and array slicing #}
                        array_to_string(regex_matches[{{ noOfColumns }}:], '')
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ noOfColumns) }}
            from extracted_array
        {%- else -%}
            {# dropExtraWithoutWarning: drop extra columns silently #}
            select
                * EXCLUDE (regex_matches)
                {%- for i in range(1, noOfColumns + 1) %},
                case
                    when array_length(regex_matches) = 0 then CAST(NULL AS VARCHAR)
                    when array_length(regex_matches) < {{ i }} then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                    when regex_matches[{{ i }}] = '' then
                        case when {{ allowBlankTokens }} then '' else CAST(NULL AS VARCHAR) end
                    else regex_matches[{{ i }}]
                end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
                {%- endfor %}
            from extracted_array
        {%- endif -%}

    {%- elif tokenize_method_lower == 'splitrows' -%}
        with regex_matches as (
            select
                *,
                regexp_extract_all({{ quoted_selected }}, '{{ regex_pattern }}') as split_tokens
            from {{ source_table }}
        ),
        exploded_tokens as (
            select
                * EXCLUDE (split_tokens),
                unnest(split_tokens) as token_value_new
            from regex_matches
        ),
        numbered_tokens as (
            select
                *,
                ROW_NUMBER() OVER (PARTITION BY {{ quoted_selected }} ORDER BY (SELECT NULL)) as token_position
            from exploded_tokens
        )
        select
            * EXCLUDE (token_value_new),
            token_value_new as {{ prophecy_basics.quote_identifier(outputRootName) }}
        from numbered_tokens
        {% if not allowBlankTokens %}
        where token_value_new != '' and token_value_new is not null
        {% endif %}

    {%- else -%}
        select
            *,
            {% for i in range(1, noOfColumns + 1) %}
            case
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', 0) = '' then null
                when regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ i }}) = '' then null
                else regexp_extract({{ quoted_selected }}, '{{ regex_pattern }}', {{ i }})
            end as {{ prophecy_basics.quote_identifier(outputRootName ~ i) }}
            {%- if not loop.last -%},{%- endif -%}
            {% endfor %}
        from {{ source_table }}
    {%- endif -%}

{%- elif output_method_lower == 'match' -%}
    select
        *,
        case
            when {{ quoted_selected }} is null then 0
            when REGEXP_MATCHES({{ quoted_selected }}, '{{ regex_pattern }}') then 1
            else 0
        end as {{ prophecy_basics.quote_identifier(matchColumnName) }}
    from {{ source_table }}
    {% if errorIfNotMatched %}
    where REGEXP_MATCHES({{ quoted_selected }}, '{{ regex_pattern }}')
    {% endif %}

{%- else -%}
    select 'ERROR: Unknown outputMethod "{{ outputMethod }}"' as error_message

{%- endif -%}

{%- endif -%}

{% endmacro %}
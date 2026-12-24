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

  Named form (gem version 2): the gem writes every argument by name and adds escapeTextValue=true. Write new calls
  this way. A call that uses none of the parameters below takes exactly the original path, so code written before
  is unchanged.
    - escapeTextValue (bool): replaceNullTextWith is escaped for the SQL string literal (an apostrophe stays a value).
    - textEmptyMode: 'leave' | 'nullToBlank' | 'blankToNull' | 'nullToCustom' (replaceNullTextWith); none = the flag.
    - numberEmptyMode: 'leave' | 'nullToZero' | 'zeroToNull' | 'nullToCustom' (replaceNullNumericWith).
    - dateEmptyMode, timeEmptyMode: 'leave' | 'nullToCustom' (replaceNullDateWith / replaceNullTimeWith).
    - removeHtmlTags, removeInvisibleCharacters (bool): run right after the NULL replacement, before trimming.
    - lettersToKeep, numbersToKeep, punctuationToKeep (string): characters Letters / Numbers / Punctuation keep.
    - excludedColumns (list or none): a list, even [], cleans every input column except those (columns added upstream
      later too) and columnNames is ignored; none cleans exactly columnNames.
    - removeColumnNullAllRows (bool): leave out the columns that hold no value in any row (all input columns).
    - removeRowNullAllCols and removeColumnNullAllRows look at the input, before any cleaning. With Blank to NULL
      (textEmptyMode='blankToNull') or 0 to NULL (numberEmptyMode='zeroToNull') they also look at the cleaned values,
      so a row or a column that cleaning made entirely NULL goes too. Both checks cover every input column; one that is
      not cleaned counts with its input value. When every column would go, no column is removed.
    - input_relations (list): set by Prophecy's planner when excludedColumns is a list or removeColumnNullAllRows is on: the
      split input, read when the model runs (its columns; one COUNT query for the NULL columns, before and after
      cleaning). Before execute, or without it, the schema argument is used and no column is removed.
    Order of steps: rows and columns entirely NULL in the input are removed; NULL replacement; HTML tags, invisible
    characters, whitespace, Letters / Punctuation / Numbers; trim; case; Blank to NULL / 0 to NULL; then, with one of
    those two on, rows and columns entirely NULL in the result are removed.
    Spaces at the start and end are trimmed after Letters / Numbers / Punctuation (the original call trims before them).
    Blank to NULL / 0 to NULL run last, so a value of only spaces becomes NULL when trimming is on.
    A set <type>EmptyMode always wins over the original replaceNull<Type> flag (an old gem switched to Leave as is stops
    replacing NULLs); without a mode the flag and value decide, as before.

  Adapter Support:
    - default__ (Databricks/Spark-style backticks; REGEXP_REPLACE patterns as implemented)
    - snowflake__, duckdb__, bigquery__ (see respective implementations for type names and regex).

  Depends on schema parameter:
    Yes

  Macro Call Example (the named call a version 2 gem writes; adjust the settings for your case, and add any of the
  named-form parameters above):
    {{ prophecy_basics.DataCleansing(
        relation_name=['my_table'],
        schema=[{"name": "id", "dataType": "integer"}, {"name": "email", "dataType": "string"}],
        modifyCase='makeLowercase', columnNames=['email'],
        replaceNullTextFields=true, replaceNullTextWith='NA',
        replaceNullForNumericFields=false, replaceNullNumericWith=0,
        trimWhiteSpace=true, removeTabsLineBreaksAndDuplicateWhitespace=false, allWhiteSpace=false,
        cleanLetters=false, cleanPunctuations=false, cleanNumbers=false, removeRowNullAllCols=false,
        replaceNullDateFields=false, replaceNullDateWith='1970-01-01',
        replaceNullTimeFields=false, replaceNullTimeWith='1970-01-01 00:00:00',
        escapeTextValue=true
    ) }}

  The positional form (the original 19 arguments in the order of the macro's signature, no escapeTextValue) is only
  for code saved before the named form existed; it keeps working unchanged. Don't write new calls that way.

  CTE Usage Example:
    Macro call (see "Macro Call Example" above):
      {{ prophecy_basics.DataCleansing(
          relation_name=['my_table'],
          schema=[{"name": "id", "dataType": "integer"}, {"name": "email", "dataType": "string"}],
          modifyCase='makeLowercase', columnNames=['email'],
          replaceNullTextFields=true, replaceNullTextWith='NA',
          replaceNullForNumericFields=false, replaceNullNumericWith=0,
          trimWhiteSpace=true, removeTabsLineBreaksAndDuplicateWhitespace=false, allWhiteSpace=false,
          cleanLetters=false, cleanPunctuations=false, cleanNumbers=false, removeRowNullAllCols=false,
          replaceNullDateFields=false, replaceNullDateWith='1970-01-01',
          replaceNullTimeFields=false, replaceNullTimeWith='1970-01-01 00:00:00',
          escapeTextValue=true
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
        replaceNullTimeWith="1970-01-01 00:00:00",
        textEmptyMode=none,
        numberEmptyMode=none,
        dateEmptyMode=none,
        timeEmptyMode=none,
        removeInvisibleCharacters=False,
        removeHtmlTags=False,
        lettersToKeep='',
        numbersToKeep='',
        punctuationToKeep='',
        escapeTextValue=False,
        excludedColumns=none,
        removeColumnNullAllRows=False,
        input_relations=none) -%}
    {#- The first 19 parameters are the gem's original positional call; a call that uses none of the parameters after
        them (every call written before the named form) takes exactly the original path below. -#}
    {%- set v1 = escapeTextValue or textEmptyMode is not none or numberEmptyMode is not none
        or dateEmptyMode is not none or timeEmptyMode is not none or removeInvisibleCharacters or removeHtmlTags
        or (lettersToKeep or '') != '' or (numbersToKeep or '') != '' or (punctuationToKeep or '') != ''
        or excludedColumns is not none or removeColumnNullAllRows -%}
    {%- if not v1 -%}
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
    {%- endif -%}

    {#- Empty values: a mode, when given, decides; an absent mode keeps the original flag and value. -#}
    {%- set textBlankToNull = false -%}
    {%- if textEmptyMode == 'leave' -%}
        {%- set replaceNullTextFields = false -%}
    {%- elif textEmptyMode == 'nullToBlank' -%}
        {%- set replaceNullTextFields = true -%}
        {%- set replaceNullTextWith = '' -%}
    {%- elif textEmptyMode == 'nullToCustom' -%}
        {%- set replaceNullTextFields = true -%}
    {%- elif textEmptyMode == 'blankToNull' -%}
        {%- set replaceNullTextFields = false -%}
        {%- set textBlankToNull = true -%}
    {%- endif -%}
    {%- set numberZeroToNull = false -%}
    {%- if numberEmptyMode == 'leave' -%}
        {%- set replaceNullForNumericFields = false -%}
    {%- elif numberEmptyMode == 'nullToZero' -%}
        {%- set replaceNullForNumericFields = true -%}
        {%- set replaceNullNumericWith = 0 -%}
    {%- elif numberEmptyMode == 'nullToCustom' -%}
        {%- set replaceNullForNumericFields = true -%}
    {%- elif numberEmptyMode == 'zeroToNull' -%}
        {%- set replaceNullForNumericFields = false -%}
        {%- set numberZeroToNull = true -%}
    {%- endif -%}
    {%- if dateEmptyMode == 'leave' -%}
        {%- set replaceNullDateFields = false -%}
    {%- elif dateEmptyMode == 'nullToCustom' -%}
        {%- set replaceNullDateFields = true -%}
    {%- endif -%}
    {%- if timeEmptyMode == 'leave' -%}
        {%- set replaceNullTimeFields = false -%}
    {%- elif timeEmptyMode == 'nullToCustom' -%}
        {%- set replaceNullTimeFields = true -%}
    {%- endif -%}
    {#- The text that replaces NULL is pasted into a SQL string literal by the adapters; escaped here so an apostrophe
        or a backslash stays part of the value. -#}
    {%- if escapeTextValue -%}
        {%- set replaceNullTextWith = prophecy_basics.dc_escape_string_body(replaceNullTextWith ~ '') -%}
    {%- endif -%}

    {#- Columns: with a split input (input_relations[0], set by Prophecy's planner) the columns are read when the model
        runs; "new input columns" cleans every column except excludedColumns; columns that are entirely NULL are left
        out. Before execute, or without a split, the schema argument is used. -#}
    {%- set schema = prophecy_basics.dc_schema_list(schema) -%}
    {%- set input_relations = input_relations if (input_relations is iterable and input_relations is not string) else [] -%}
    {%- set input_relation = input_relations[0] if (input_relations | length > 0 and input_relations[0] is not none and (input_relations[0] ~ '') | trim != '') else none -%}
    {%- set every_column = excludedColumns is not none -%}
    {%- set columnNames = columnNames if columnNames is not none else [] -%}
    {#- typed_schema: the schema holds the types the warehouse reports (e.g. timestamp_ntz), not the gem's names -#}
    {%- set typed_schema = (every_column or removeColumnNullAllRows) and execute and input_relation is not none -%}
    {%- if typed_schema -%}
        {%- set schema = prophecy_basics.dc_runtime_schema(input_relation) -%}
    {%- endif -%}
    {%- if every_column -%}
        {%- set excluded = [] -%}
        {%- for c in (excludedColumns or []) -%}
            {%- do excluded.append((c ~ '') | lower) -%}
        {%- endfor -%}
        {%- set picked = [] -%}
        {%- for c in schema -%}
            {%- if (c.name | lower) not in excluded -%}
                {%- do picked.append(c.name) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- set columnNames = picked -%}
    {%- endif -%}
    {#- Each column's kind (text, number, date, time, other) decides which options apply; its type is kept for casts. -#}
    {%- set column_kinds = {} -%}
    {%- for c in schema -%}
        {%- do column_kinds.update({(c.name | lower): prophecy_basics.dc_kind(c.dataType)}) -%}
    {%- endfor -%}

    {#- The cleaning options, passed as they are to the adapter for the SELECT and for the cleaned columns' check. -#}
    {%- set cleaning = {
        'modifyCase': modifyCase,
        'replaceNullTextFields': replaceNullTextFields,
        'replaceNullTextWith': replaceNullTextWith,
        'replaceNullForNumericFields': replaceNullForNumericFields,
        'replaceNullNumericWith': replaceNullNumericWith,
        'trimWhiteSpace': trimWhiteSpace,
        'removeTabsLineBreaksAndDuplicateWhitespace': removeTabsLineBreaksAndDuplicateWhitespace,
        'allWhiteSpace': allWhiteSpace,
        'cleanLetters': cleanLetters,
        'cleanPunctuations': cleanPunctuations,
        'cleanNumbers': cleanNumbers,
        'replaceNullDateFields': replaceNullDateFields,
        'replaceNullDateWith': replaceNullDateWith,
        'replaceNullTimeFields': replaceNullTimeFields,
        'replaceNullTimeWith': replaceNullTimeWith,
        'textBlankToNull': textBlankToNull,
        'numberZeroToNull': numberZeroToNull,
        'removeInvisibleCharacters': removeInvisibleCharacters,
        'removeHtmlTags': removeHtmlTags,
        'lettersToKeep': lettersToKeep or '',
        'numbersToKeep': numbersToKeep or '',
        'punctuationToKeep': punctuationToKeep or '',
        'columnKinds': column_kinds,
        'typedSchema': typed_schema
    } -%}
    {#- Only Blank to NULL and 0 to NULL turn a value into NULL, so only they need the check on the cleaned values. -#}
    {%- set makes_nulls = (textBlankToNull or numberZeroToNull) and columnNames | length > 0 -%}

    {%- set made_null = [] -%}
    {%- if removeColumnNullAllRows and execute and input_relation is not none -%}
        {%- set cleaned = {} -%}
        {%- if makes_nulls -%}
            {%- set cleaned = adapter.dispatch('DataCleansing', 'prophecy_basics')(relation_name, schema,
                columnNames=columnNames, expressionsOnly=true, **cleaning) -%}
        {%- endif -%}
        {%- set null_columns = prophecy_basics.dc_null_columns(input_relation, schema, cleaned) -%}
        {#- every column entirely NULL (or no schema yet): nothing is removed, since a SELECT needs a column -#}
        {%- if null_columns.input | length + null_columns.cleaned | length < schema | length -%}
            {#- NULL only once cleaned: left out after the cleaning, since the row check on the input needs its values -#}
            {%- set made_null = null_columns.cleaned -%}
            {%- set kept = [] -%}
            {%- for c in schema -%}
                {%- if (c.name | lower) not in null_columns.input -%}
                    {%- do kept.append(c) -%}
                {%- endif -%}
            {%- endfor -%}
            {%- set schema = kept -%}
            {%- set kept_names = [] -%}
            {%- for n in columnNames -%}
                {%- if (n | lower) not in null_columns.input -%}
                    {%- do kept_names.append(n) -%}
                {%- endif -%}
            {%- endfor -%}
            {%- set columnNames = kept_names -%}
        {%- endif -%}
    {%- endif -%}

    {%- set cleansed_sql = adapter.dispatch('DataCleansing', 'prophecy_basics')(relation_name, schema,
        columnNames=columnNames, removeRowNullAllCols=removeRowNullAllCols,
        selectFromSchema=removeColumnNullAllRows and schema | length > 0, **cleaning) -%}
    {%- set check_rows = removeRowNullAllCols and makes_nulls and schema | length > 0 -%}
    {%- if check_rows or made_null | length > 0 -%}
        {{ return(prophecy_basics.dc_after_cleaning(cleansed_sql, schema, made_null, check_rows)) }}
    {%- endif -%}
    {{ return(cleansed_sql) }}
{% endmacro %}


{# ───────────── Helpers for the named form ───────────── #}

{# The schema argument as a list of {name, dataType}: a list, or its JSON text. #}
{% macro dc_schema_list(schema) -%}
    {%- if schema is string -%}
        {{ return(fromjson(schema) if schema | trim != '' else []) }}
    {%- endif -%}
    {{ return(schema or []) }}
{%- endmacro %}

{# The body of a SQL string literal holding `value` (the quotes are the caller's), per warehouse. #}
{% macro dc_escape_string_body(value) -%}
    {{ return(adapter.dispatch('dc_escape_string_body', 'prophecy_basics')(value)) }}
{%- endmacro %}
{% macro default__dc_escape_string_body(value) -%}
    {#- Databricks, Snowflake, BigQuery: backslash escapes in string literals -#}
    {{ return(value | replace('\\', '\\\\') | replace("'", "\\'")) }}
{%- endmacro %}
{% macro duckdb__dc_escape_string_body(value) -%}
    {{ return(value | replace("'", "''")) }}
{%- endmacro %}

{# A regular expression as a complete SQL string literal, per warehouse. #}
{% macro dc_regex_literal(pattern) -%}
    {{ return(adapter.dispatch('dc_regex_literal', 'prophecy_basics')(pattern)) }}
{%- endmacro %}
{% macro default__dc_regex_literal(pattern) -%}
    {{ return("'" ~ prophecy_basics.default__dc_escape_string_body(pattern) ~ "'") }}
{%- endmacro %}
{% macro duckdb__dc_regex_literal(pattern) -%}
    {{ return("'" ~ (pattern | replace("'", "''")) ~ "'") }}
{%- endmacro %}

{# `chars` (ASCII letters or digits) without the ones in `keep`, as the inside of a regex character class. #}
{% macro dc_class_without(chars, keep) -%}
    {%- set out = [] -%}
    {%- for ch in chars -%}
        {%- if ch not in (keep or '') -%}
            {%- do out.append(ch) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(out | join('')) }}
{%- endmacro %}

{# `keep` with every character escaped for a regex character class. #}
{% macro dc_class_escape(keep) -%}
    {%- set out = [] -%}
    {%- for ch in (keep or '') -%}
        {#- ASCII punctuation and space are escaped (\& also stops Java's && class intersection); any other character,
            such as a non-ASCII one, goes in as is: RE2 (DuckDB, BigQuery) rejects a backslash before it -#}
        {%- if ch in ' !"#$%&\'()*+,-./:;<=>?@[\\]^_`{|}~' -%}
            {%- do out.append('\\' ~ ch) -%}
        {%- else -%}
            {%- do out.append(ch) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(out | join('')) }}
{%- endmacro %}

{# The regex of the characters to remove for Letters / Numbers / Punctuation with characters to keep.
   `kind`: letters | numbers | punctuation; `space` is the dialect's whitespace class inside brackets. #}
{% macro dc_keep_pattern(kind, keep, space) -%}
    {%- if kind == 'letters' -%}
        {%- set cls = prophecy_basics.dc_class_without('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz', keep) -%}
        {{ return('[' ~ cls ~ ']' if cls != '' else '') }}
    {%- elif kind == 'numbers' -%}
        {%- set cls = prophecy_basics.dc_class_without('0123456789', keep) -%}
        {{ return('[' ~ cls ~ ']' if cls != '' else '') }}
    {%- else -%}
        {{ return('[^a-zA-Z0-9' ~ space ~ prophecy_basics.dc_class_escape(keep) ~ ']') }}
    {%- endif -%}
{%- endmacro %}

{# REGEXP_REPLACE(expr, pattern, '') with a pattern written for this warehouse ('' when there is nothing to remove). #}
{% macro dc_strip(expr, pattern) -%}
    {%- if pattern == '' -%}
        {{ return(expr) }}
    {%- endif -%}
    {{ return(adapter.dispatch('dc_strip', 'prophecy_basics')(expr, pattern)) }}
{%- endmacro %}
{% macro default__dc_strip(expr, pattern) -%}
    {{ return("REGEXP_REPLACE(" ~ expr ~ ", " ~ prophecy_basics.dc_regex_literal(pattern) ~ ", '')") }}
{%- endmacro %}
{% macro duckdb__dc_strip(expr, pattern) -%}
    {{ return("regexp_replace(" ~ expr ~ ", " ~ prophecy_basics.dc_regex_literal(pattern) ~ ", '', 'g')") }}
{%- endmacro %}

{# Removes HTML tags. #}
{% macro dc_html(expr) -%}
    {{ return(prophecy_basics.dc_strip(expr, '<[^>]*>')) }}
{%- endmacro %}

{# Removes zero-width spaces and joiners (U+200B-U+200D), soft hyphens (U+00AD) and byte-order marks (U+FEFF). #}
{% macro dc_invisible(expr) -%}
    {{ return(adapter.dispatch('dc_invisible', 'prophecy_basics')(expr)) }}
{%- endmacro %}
{% macro default__dc_invisible(expr) -%}
    {#- Databricks (Java regex), BigQuery and DuckDB (RE2) all read \x{hhhh} -#}
    {{ return(prophecy_basics.dc_strip(expr, '[\\x{200B}\\x{200C}\\x{200D}\\x{00AD}\\x{FEFF}]')) }}
{%- endmacro %}
{% macro snowflake__dc_invisible(expr) -%}
    {#- a namespace: a plain set inside the loop would not outlive it -#}
    {%- set acc = namespace(out=expr) -%}
    {%- for code in [8203, 8204, 8205, 173, 65279] -%}
        {%- set acc.out = "REPLACE(" ~ acc.out ~ ", CHR(" ~ code ~ "), '')" -%}
    {%- endfor -%}
    {{ return(acc.out) }}
{%- endmacro %}

{# The columns of a relation when the model runs, as {name, dataType} with the type the warehouse reports (used as is
   for casts; dc_kind says which options apply to it). #}
{% macro dc_runtime_schema(relation) -%}
    {%- set out = [] -%}
    {%- for c in adapter.get_columns_in_relation(relation) -%}
        {%- do out.append({'name': c.name ~ '', 'dataType': c.data_type ~ ''}) -%}
    {%- endfor -%}
    {{ return(out) }}
{%- endmacro %}

{# The kind of a column type, which decides the options that apply to it: 'text', 'number', 'date', 'time' (every
   timestamp: timestamp, timestamp_ntz / _ltz / _tz, timestamp with time zone, DuckDB timestamp_s / _ms / _ns,
   datetime) or 'other'. The type is a warehouse type (read when the model runs) or the gem's schema name (String,
   Decimal(6, 1), TimestampTZ ...); case, a precision and a parameter list are ignored. Timestamps are matched by family,
   so a new variant needs no change here; `time` alone is not a timestamp. #}
{% macro dc_kind(dtype) -%}
    {{ return(adapter.dispatch('dc_kind', 'prophecy_basics')(dtype)) }}
{%- endmacro %}
{% macro dc_kind_of(dtype, text_names, number_names) -%}
    {%- set base = ((dtype or '') ~ '') | lower | trim -%}
    {#- a list (DuckDB TIMESTAMP[], DECIMAL(10,2)[], INTEGER[3]) is not its element's kind -#}
    {%- if base.endswith(']') -%}
        {{ return('other') }}
    {%- endif -%}
    {%- set base = base.split('(')[0].split('<')[0] | trim -%}
    {%- if base.startswith('timestamp') or base == 'datetime' -%}
        {{ return('time') }}
    {%- elif base == 'date' -%}
        {{ return('date') }}
    {%- elif base in text_names -%}
        {{ return('text') }}
    {%- elif base in number_names -%}
        {{ return('number') }}
    {%- endif -%}
    {{ return('other') }}
{%- endmacro %}
{% macro dc_text_names() -%}
    {{ return(['string', 'varchar', 'char', 'character', 'character varying', 'char varying', 'nvarchar', 'nchar',
               'text', 'bpchar']) }}
{%- endmacro %}
{% macro dc_number_names() -%}
    {{ return(['tinyint', 'smallint', 'int', 'integer', 'bigint', 'byte', 'short', 'long', 'decimal', 'dec', 'numeric',
               'number', 'float', 'double', 'double precision', 'real', 'float4', 'float8', 'int2', 'int4', 'int8']) }}
{%- endmacro %}
{% macro default__dc_kind(dtype) -%}
    {#- Databricks: also varchar(n) / char(n) columns are text -#}
    {{ return(prophecy_basics.dc_kind_of(dtype, prophecy_basics.dc_text_names(), prophecy_basics.dc_number_names())) }}
{%- endmacro %}
{% macro snowflake__dc_kind(dtype) -%}
    {#- Snowflake: NUMBER(p, s), BYTEINT; text reported as character varying(n) -#}
    {{ return(prophecy_basics.dc_kind_of(dtype, prophecy_basics.dc_text_names(),
                                         prophecy_basics.dc_number_names() + ['byteint', 'fixed'])) }}
{%- endmacro %}
{% macro bigquery__dc_kind(dtype) -%}
    {{ return(prophecy_basics.dc_kind_of(dtype, prophecy_basics.dc_text_names(),
                                         prophecy_basics.dc_number_names() + ['int64', 'float64', 'bignumeric', 'bigdecimal', 'byteint'])) }}
{%- endmacro %}
{#- The type a BigQuery CAST can name for a schema type: BigQuery refuses a parameterized type in a CAST
    ("Parameterized types are not allowed in CAST expressions"), so NUMERIC(38, 9), BIGNUMERIC(38, 18) or STRING(10)
    lose their parameters. A NUMERIC / DECIMAL whose scale is over 9 or with more than 29 integer digits is a
    BIGNUMERIC in BigQuery, so it is cast to BIGNUMERIC and keeps its digits. -#}
{% macro bigquery__dc_cast_type(dtype) -%}
    {%- set t = (dtype or '') | trim -%}
    {%- set base = t.split('(')[0] | trim | lower -%}
    {%- if base == 'float' -%}
        {{ return('FLOAT64') }}
    {%- endif -%}
    {%- if '(' not in t or base not in ['numeric', 'decimal', 'bignumeric', 'bigdecimal', 'string', 'bytes'] -%}
        {{ return(dtype) }}
    {%- endif -%}
    {%- if base in ['numeric', 'decimal'] -%}
        {%- set params = t.split('(', 1)[1].split(')')[0].split(',') -%}
        {%- set precision = (params[0] | trim | int) if params | length > 0 else 0 -%}
        {%- set scale = (params[1] | trim | int) if params | length > 1 else 0 -%}
        {{ return('BIGNUMERIC' if (scale > 9 or precision - scale > 29) else 'NUMERIC') }}
    {%- endif -%}
    {{ return({'bignumeric': 'BIGNUMERIC', 'bigdecimal': 'BIGNUMERIC', 'string': 'STRING', 'bytes': 'BYTES'}[base]) }}
{%- endmacro %}
{% macro duckdb__dc_kind(dtype) -%}
    {#- DuckDB: unsigned and wide integers; dbt reports a VARCHAR as character varying(256) -#}
    {{ return(prophecy_basics.dc_kind_of(dtype, prophecy_basics.dc_text_names(),
                                         prophecy_basics.dc_number_names() + ['int1', 'int16', 'int32', 'int64', 'int128',
                                         'hugeint', 'uhugeint', 'utinyint', 'usmallint', 'uinteger', 'ubigint', 'varint',
                                         'signed'])) }}
{%- endmacro %}

{# The value that replaces NULL in a time column of type `dtype`, in that column's own type. With the warehouse's type
   (typed) it is a cast to that type. With only the gem's schema, where every timestamp variant reads "Timestamp", it is
   a value the warehouse widens to the column's own type in COALESCE, so a timestamp_ntz, _ltz or _tz column keeps its
   type (and its values their offset). #}
{% macro dc_time_fill(value, dtype, typed) -%}
    {%- if typed and dtype -%}
        {{ return("CAST('" ~ value ~ "' AS " ~ dtype ~ ")") }}
    {%- endif -%}
    {{ return(adapter.dispatch('dc_time_fill_untyped', 'prophecy_basics')(value, dtype)) }}
{%- endmacro %}
{% macro default__dc_time_fill_untyped(value, dtype) -%}
    {#- Databricks: COALESCE(timestamp, string) would be a string; timestamp_ntz widens to the column's type
        (timestamp_ntz stays, timestamp stays timestamp: the value is read in the session time zone, as before) -#}
    {{ return("CAST('" ~ value ~ "' AS TIMESTAMP_NTZ)") }}
{%- endmacro %}
{% macro snowflake__dc_time_fill_untyped(value, dtype) -%}
    {#- Snowflake and DuckDB turn a string literal into the other argument's type -#}
    {{ return("'" ~ value ~ "'") }}
{%- endmacro %}
{% macro duckdb__dc_time_fill_untyped(value, dtype) -%}
    {{ return("'" ~ value ~ "'") }}
{%- endmacro %}
{% macro bigquery__dc_time_fill_untyped(value, dtype) -%}
    {#- BigQuery: the gem's schema tells Timestamp from Datetime, the only two timestamp types -#}
    {{ return("CAST('" ~ value ~ "' AS " ~ (dtype or 'TIMESTAMP') ~ ")") }}
{%- endmacro %}

{# The (lower-cased) names of the columns of `relation` that hold no value in any row: `input`, in the input itself, and
   `cleaned`, only once cleaned. Both are empty when it has no rows. The `cleaned` argument is the SQL of each cleaned
   column by upper-cased name (an adapter's expressionsOnly); empty checks the input alone. One query counts both. #}
{% macro dc_null_columns(relation, schema, cleaned={}) -%}
    {%- set out = {'input': [], 'cleaned': []} -%}
    {%- if schema | length == 0 -%}
        {{ return(out) }}
    {%- endif -%}
    {%- set counts = ['COUNT(*) AS dc_rows'] -%}
    {%- for c in schema -%}
        {%- do counts.append('COUNT(' ~ prophecy_basics.dc_quote(c.name) ~ ') AS dc_n' ~ loop.index0) -%}
    {%- endfor -%}
    {%- set cleaned_names = [] -%}
    {%- for c in schema if (c.name | upper) in cleaned -%}
        {%- do counts.append('COUNT(' ~ cleaned[c.name | upper] ~ ') AS dc_c' ~ loop.index0) -%}
        {%- do cleaned_names.append(c.name | lower) -%}
    {%- endfor -%}
    {%- set result = run_query('SELECT ' ~ counts | join(', ') ~ ' FROM ' ~ relation) -%}
    {%- set row = result.rows[0] -%}
    {%- if (row[0] | int) == 0 -%}
        {{ return(out) }}
    {%- endif -%}
    {%- for c in schema -%}
        {%- if (row[loop.index] | int) == 0 -%}
            {%- do out.input.append(c.name | lower) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- for name in cleaned_names -%}
        {%- if (row[schema | length + loop.index] | int) == 0 and name not in out.input -%}
            {%- do out.cleaned.append(name) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(out) }}
{%- endmacro %}

{# The check on the cleaned values. `sql` is a complete SELECT with the columns of `schema`; the result leaves out the
   columns named in `made_null` and, with `check_rows`, the rows where every column is NULL. #}
{% macro dc_after_cleaning(sql, schema, made_null, check_rows) -%}
    {%- set kept = [] -%}
    {%- set conds = [] -%}
    {%- for c in schema if (c.name | lower) not in made_null -%}
        {%- do kept.append(prophecy_basics.dc_quote(c.name)) -%}
        {%- do conds.append(prophecy_basics.dc_quote(c.name) ~ ' IS NOT NULL') -%}
    {%- endfor -%}
    {{ return('WITH cleansed_rows AS (\n' ~ sql ~ '\n)\nSELECT ' ~ (kept | join(', ') if made_null | length > 0 else '*')
        ~ ' FROM cleansed_rows' ~ (' WHERE ' ~ conds | join(' OR ') if check_rows else '')) }}
{%- endmacro %}

{% macro dc_quote(name) -%}
    {{ return(adapter.dispatch('dc_quote', 'prophecy_basics')(name)) }}
{%- endmacro %}
{% macro default__dc_quote(name) -%}
    {{ return('`' ~ name ~ '`') }}
{%- endmacro %}
{% macro snowflake__dc_quote(name) -%}
    {{ return('"' ~ name ~ '"') }}
{%- endmacro %}
{% macro duckdb__dc_quote(name) -%}
    {{ return(prophecy_basics.quote_identifier(name)) }}
{%- endmacro %}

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
        replaceNullTimeWith="1970-01-01 00:00:00",
        textBlankToNull=False,
        numberZeroToNull=False,
        removeInvisibleCharacters=False,
        removeHtmlTags=False,
        lettersToKeep='',
        numbersToKeep='',
        punctuationToKeep='',
        selectFromSchema=False,
        columnKinds=none,
        typedSchema=False,
        expressionsOnly=False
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
    {% if columnNames | length == 0 and not selectFromSchema %}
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

    {% for col_name in columnNames %}
        {% set lookup_key = col_name | lower %}
        {% set actual_name = col_name_map.get(lookup_key, col_name) %}
        {% set dtype = col_type_map.get(lookup_key) %}
        {% set base_type = (dtype or '').split('(')[0] | trim %}
        {% set col_expr = bt ~ actual_name ~ bt %}

        {# named form (columnKinds given): the column's kind decides which options apply, every timestamp is a time
           column, and a column no option changed is passed through as it is. The original call keeps its checks. #}
        {% set kind = columnKinds.get(lookup_key, 'other') if columnKinds is not none else none %}
        {% set is_num = (kind == 'number') if kind is not none else (base_type in numeric_types) %}
        {% set is_text = (kind == 'text') if kind is not none else (base_type == "string") %}
        {% set is_date = (kind == 'date') if kind is not none else (base_type == 'date') %}
        {% set original_expr = col_expr %}

        {# numeric null replacement #}
        {% if is_num and replaceNullForNumericFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ (replaceNullNumericWith | string) ~ ")" %}
        {% endif %}

        {# string rules #}
        {% if is_text %}
            {% if replaceNullTextFields %}
                {% set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ replaceNullTextWith ~ "')" %}
            {% endif %}
            {% if removeHtmlTags %}
                {% set col_expr = prophecy_basics.dc_html(col_expr) %}
            {% endif %}
            {% if removeInvisibleCharacters %}
                {% set col_expr = prophecy_basics.dc_invisible(col_expr) %}
            {% endif %}
            {% if trimWhiteSpace and kind is none %}
                {% set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" %}
            {% endif %}
            {% if removeTabsLineBreaksAndDuplicateWhitespace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', ' ')" %}
            {% endif %}
            {% if allWhiteSpace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', '')" %}
            {% endif %}
            {% if cleanLetters and lettersToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('letters', lettersToKeep, '\\s')) %}
            {% elif cleanLetters %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[A-Za-z]+', '')" %}
            {% endif %}
            {% if cleanPunctuations and punctuationToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('punctuation', punctuationToKeep, '\\s')) %}
            {% elif cleanPunctuations %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[^a-zA-Z0-9\\\\s]', '')" %}
            {% endif %}
            {% if cleanNumbers and numbersToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('numbers', numbersToKeep, '\\s')) %}
            {% elif cleanNumbers %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\d+', '')" %}
            {% endif %}
            {# named form: trim after Letters / Punctuation / Numbers, which can leave spaces at the edges ("12 Bob 34" -> "Bob") #}
            {% if trimWhiteSpace and kind is not none %}
                {% set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" %}
            {% endif %}

            {% if modifyCase == 'makeLowercase' %}
                {% set col_expr = "LOWER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeUppercase' %}
                {% set col_expr = "UPPER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeTitlecase' %}
                {% set col_expr = "INITCAP(" ~ col_expr ~ ")" %}
            {% endif %}
        {% endif %}

        {# blank text / zero numbers to NULL (named form), after every other text rule #}
        {% if is_text and textBlankToNull %}
            {% set col_expr = "NULLIF(" ~ col_expr ~ ", '')" %}
        {% endif %}
        {% if is_num and numberZeroToNull %}
            {% set col_expr = "NULLIF(" ~ col_expr ~ ", 0)" %}
        {% endif %}

        {# date / timestamp null replacement #}
        {% if is_date and replaceNullDateFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ replaceNullDateWith ~ "')" %}
        {% endif %}
        {% if kind is none and base_type == 'timestamp' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", TIMESTAMP '" ~ replaceNullTimeWith ~ "')" %}
        {% endif %}
        {% if kind == 'time' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ prophecy_basics.dc_time_fill(replaceNullTimeWith, dtype, typedSchema) ~ ")" %}
        {% endif %}

        {# final cast back to original dtype; store override #}
        {% set final_expr = "CAST(" ~ col_expr ~ " AS " ~ dtype ~ ")" %}
        {# named form: varchar(n) / char(n) text is cast to string (CHAR(n) would pad the trimmed value back) #}
        {% if kind == 'text' %}
            {% set final_expr = "CAST(" ~ col_expr ~ " AS string)" %}
        {% endif %}
        {# a time column already has its own type (dc_time_fill) #}
        {% if kind == 'time' %}
            {% set final_expr = col_expr %}
        {% endif %}
        {% if kind is none or col_expr != original_expr %}
            {% do override_map.update({ (col_name | upper): final_expr }) %}
        {% endif %}
    {% endfor %}

    {# the cleaned columns' SQL alone, by upper-cased name (dc_null_columns counts them) #}
    {% if expressionsOnly %}
        {{ return(override_map) }}
    {% endif %}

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
        replaceNullTimeWith="1970-01-01 00:00:00",
        textBlankToNull=False,
        numberZeroToNull=False,
        removeInvisibleCharacters=False,
        removeHtmlTags=False,
        lettersToKeep='',
        numbersToKeep='',
        punctuationToKeep='',
        selectFromSchema=False,
        columnKinds=none,
        typedSchema=False,
        expressionsOnly=False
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
    {%- if columnNames | length > 0 or selectFromSchema -%}
        {%- set columns_to_select = [] -%}
        {%- set override_map = {} -%}
        {%- set col_type_map = {} -%}
        {%- set col_name_map = {} -%}
        {%- for col in schema -%}
            {%- set col_type_map = col_type_map.update({ col.name | lower: col.dataType | lower }) -%}
            {%- set col_name_map = col_name_map.update({ col.name | lower: col.name }) -%}
        {%- endfor -%}
        {%- set numeric_types = ["number", "float"] -%}

        {{ log(col_type_map, info = True) }}
        {%- for col_name in columnNames -%}
            {%- set lookup_key = col_name | lower -%}
            {%- set actual_name = col_name_map.get(lookup_key, col_name) -%}
            {%- set col_expr = '"' ~ actual_name ~ '"' -%}
            {%- set dtype = col_type_map.get(lookup_key) -%}
            {%- set base_type = (dtype or '').split('(')[0] | trim -%}
            {# named form (columnKinds given): the column's kind decides which options apply, every timestamp is a time
               column, and a column no option changed is passed through as it is. The original call keeps its checks. #}
            {%- set kind = columnKinds.get(lookup_key, 'other') if columnKinds is not none else none -%}
            {%- set is_num = (kind == 'number') if kind is not none else (base_type in numeric_types) -%}
            {%- set is_text = (kind == 'text') if kind is not none else (base_type == "string") -%}
            {%- set is_date = (kind == 'date') if kind is not none else (base_type == 'date') -%}
            {%- set original_expr = col_expr -%}

            {%- if is_num -%}
                {%- if replaceNullForNumericFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ replaceNullNumericWith | string ~ ")" -%}
                {%- endif -%}
            {%- endif -%}

            {%- if is_text -%}

                {%- if replaceNullTextFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ replaceNullTextWith ~ "')" -%}
                {%- endif -%}
            {%- if removeHtmlTags -%}
                {%- set col_expr = prophecy_basics.dc_html(col_expr) -%}
            {%- endif -%}
            {%- if removeInvisibleCharacters -%}
                {%- set col_expr = prophecy_basics.dc_invisible(col_expr) -%}
            {%- endif -%}

                {%- if trimWhiteSpace and kind is none -%}
                    {%- set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" -%}
                {%- endif -%}

                {%- if removeTabsLineBreaksAndDuplicateWhitespace -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', ' ')" -%}
                {%- endif -%}

                {%- if allWhiteSpace -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\s+', '')" -%}
                {%- endif -%}

                {%- if cleanLetters and lettersToKeep != '' -%}
                {%- set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('letters', lettersToKeep, '\\s')) -%}
            {%- elif cleanLetters -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[A-Za-z]+', '')" -%}
                {%- endif -%}

                {%- if cleanPunctuations and punctuationToKeep != '' -%}
                {%- set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('punctuation', punctuationToKeep, '\\s')) -%}
            {%- elif cleanPunctuations -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '[^a-zA-Z0-9\\\\s]', '')" -%}
                {%- endif -%}

                {%- if cleanNumbers and numbersToKeep != '' -%}
                {%- set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('numbers', numbersToKeep, '\\s')) -%}
            {%- elif cleanNumbers -%}
                    {%- set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", '\\\\d+', '')" -%}
                {%- endif -%}

                {#- named form: trim after Letters / Punctuation / Numbers, which can leave spaces at the edges ("12 Bob 34" -> "Bob") -#}
                {%- if trimWhiteSpace and kind is not none -%}
                    {%- set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" -%}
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

            {%- if is_text and textBlankToNull -%}
                {%- set col_expr = "NULLIF(" ~ col_expr ~ ", '')" -%}
            {%- endif -%}
            {%- if is_num and numberZeroToNull -%}
                {%- set col_expr = "NULLIF(" ~ col_expr ~ ", 0)" -%}
            {%- endif -%}

            {%- if is_date -%}
                {%- if replaceNullDateFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ replaceNullDateWith ~ "')" -%}
                {%- endif -%}
            {%- endif -%}

            {%- if kind is none and base_type == "timestamp" -%}
                {%- if replaceNullTimeFields -%}
                    {%- set col_expr = "COALESCE(" ~ col_expr ~ ", TIMESTAMP '" ~ replaceNullTimeWith ~ "')" -%}
                {%- endif -%}
            {%- endif -%}
            {%- if kind == 'time' and replaceNullTimeFields -%}
                {%- set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ prophecy_basics.dc_time_fill(replaceNullTimeWith, dtype, typedSchema) ~ ")" -%}
            {%- endif -%}

            {{ log("Appending transformed column expression", info=True) }}
            {#- named form: a column no option changed is passed through; a time column already has its own type -#}
            {%- if kind is none or col_expr != original_expr -%}
                {%- if kind != 'time' -%}
                    {%- set col_expr = col_expr ~ "::" ~ dtype -%}
                {%- endif -%}
                {%- do columns_to_select.append(col_expr ~ ' AS ' ~ '"' ~ actual_name ~ '"') -%}
                {%- do override_map.update({(col_name | upper): col_expr}) -%}
            {%- endif -%}
        {%- endfor -%}
        {#- the cleaned columns' SQL alone, by upper-cased name (dc_null_columns counts them) -#}
        {%- if expressionsOnly -%}
            {{ return(override_map) }}
        {%- endif -%}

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
            {%- if columns_to_select or selectFromSchema -%}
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
        replaceNullTimeWith="1970-01-01 00:00:00",
        textBlankToNull=False,
        numberZeroToNull=False,
        removeInvisibleCharacters=False,
        removeHtmlTags=False,
        lettersToKeep='',
        numbersToKeep='',
        punctuationToKeep='',
        selectFromSchema=False,
        columnKinds=none,
        typedSchema=False,
        expressionsOnly=False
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
    {% if columnNames | length == 0 and not selectFromSchema %}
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

    {% for col_name in columnNames %}
        {% set lookup_key = col_name | lower %}
        {% set actual_name = col_name_map.get(lookup_key, col_name) %}
        {% set dtype = col_type_map.get(lookup_key) %}
        {% set base_type = (dtype or '').split('(')[0] | trim %}
        {% set col_expr = prophecy_basics.quote_identifier(actual_name) %}

        {# named form (columnKinds given): the column's kind decides which options apply, every timestamp is a time
           column, and a column no option changed is passed through as it is. The original call keeps its checks. #}
        {% set kind = columnKinds.get(lookup_key, 'other') if columnKinds is not none else none %}
        {% set is_num = (kind == 'number') if kind is not none else (base_type in numeric_types) %}
        {% set is_text = (kind == 'text') if kind is not none else (base_type == "string") %}
        {% set is_date = (kind == 'date') if kind is not none else (base_type == 'date') %}
        {% set original_expr = col_expr %}

        {# numeric null replacement #}
        {% if is_num and replaceNullForNumericFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ (replaceNullNumericWith | string) ~ ")" %}
        {% endif %}

        {# string rules #}
        {% if is_text %}
            {% if replaceNullTextFields %}
                {% set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ replaceNullTextWith ~ "')" %}
            {% endif %}
            {% if removeHtmlTags %}
                {% set col_expr = prophecy_basics.dc_html(col_expr) %}
            {% endif %}
            {% if removeInvisibleCharacters %}
                {% set col_expr = prophecy_basics.dc_invisible(col_expr) %}
            {% endif %}
            {% if trimWhiteSpace and kind is none %}
                {% set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" %}
            {% endif %}
            {% if removeTabsLineBreaksAndDuplicateWhitespace %}
                -- Collapse multiple whitespaces/tabs/newlines into a single space
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[[:space:]]+', ' ', 'g')" %}
            {% endif %}
            {% if allWhiteSpace %}
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[[:space:]]', '', 'g')" %}
            {% endif %}
            {% if cleanLetters and lettersToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('letters', lettersToKeep, '[:space:]')) %}
            {% elif cleanLetters %}
                -- Remove ALL letters (a-z, A-Z)
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[A-Za-z]', '', 'g')" %}
            {% endif %}
            {% if cleanPunctuations and punctuationToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('punctuation', punctuationToKeep, '[:space:]')) %}
            {% elif cleanPunctuations %}
                -- Remove punctuation: keep only letters, numbers, and spaces
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[^A-Za-z0-9[:space:]]', '', 'g')" %}
            {% endif %}
            {% if cleanNumbers and numbersToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('numbers', numbersToKeep, '[:space:]')) %}
            {% elif cleanNumbers %}
                -- Remove ALL digits
                {% set col_expr = "regexp_replace(" ~ col_expr ~ ", '[0-9]', '', 'g')" %}
            {% endif %}
            {# named form: trim after Letters / Punctuation / Numbers, which can leave spaces at the edges ("12 Bob 34" -> "Bob") #}
            {% if trimWhiteSpace and kind is not none %}
                {% set col_expr = "LTRIM(RTRIM(" ~ col_expr ~ "))" %}
            {% endif %}

            {% if modifyCase == 'makeLowercase' %}
                {% set col_expr = "LOWER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeUppercase' %}
                {% set col_expr = "UPPER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == "makeTitlecase" %}
                {% set col_expr = "array_to_string([upper(substr(w, 1, 1)) || substr(w, 2) for w in regexp_split_to_array(LOWER(" ~ col_expr ~ "), '[[:space:]]+')], ' ')" %}
            {% endif %}
        {% endif %}

        {# blank text / zero numbers to NULL (named form), after every other text rule #}
        {% if is_text and textBlankToNull %}
            {% set col_expr = "NULLIF(" ~ col_expr ~ ", '')" %}
        {% endif %}
        {% if is_num and numberZeroToNull %}
            {% set col_expr = "NULLIF(" ~ col_expr ~ ", 0)" %}
        {% endif %}

        {# date / timestamp null replacement #}
        {% if is_date and replaceNullDateFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ replaceNullDateWith ~ "')" %}
        {% endif %}
        {% if kind is none and base_type == 'timestamp' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", CAST('" ~ replaceNullTimeWith ~ "' AS TIMESTAMP))" %}
        {% endif %}
        {% if kind == 'time' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ prophecy_basics.dc_time_fill(replaceNullTimeWith, dtype, typedSchema) ~ ")" %}
        {% endif %}

        {# final cast back to original dtype; store override #}
        {% set final_expr = "CAST(" ~ col_expr ~ " AS " ~ dtype ~ ")" %}
        {# a time column already has its own type (dc_time_fill) #}
        {% if kind == 'time' %}
            {% set final_expr = col_expr %}
        {% endif %}
        {% if kind is none or col_expr != original_expr %}
            {% do override_map.update({ (col_name | upper): final_expr }) %}
        {% endif %}
    {% endfor %}

    {# the cleaned columns' SQL alone, by upper-cased name (dc_null_columns counts them) #}
    {% if expressionsOnly %}
        {{ return(override_map) }}
    {% endif %}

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
        replaceNullTimeWith="1970-01-01 00:00:00",
        textBlankToNull=False,
        numberZeroToNull=False,
        removeInvisibleCharacters=False,
        removeHtmlTags=False,
        lettersToKeep='',
        numbersToKeep='',
        punctuationToKeep='',
        selectFromSchema=False,
        columnKinds=none,
        typedSchema=False,
        expressionsOnly=False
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
    {% if columnNames | length == 0 and not selectFromSchema %}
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

    {% for col_name in columnNames %}
        {% set lookup_key = col_name | lower %}
        {% set actual_name = col_name_map.get(lookup_key, col_name) %}
        {% set dtype = col_type_map.get(lookup_key) %}
        {% set base_type = (dtype or '').split('(')[0] | trim %}
        {% set col_expr = bt ~ actual_name ~ bt %}

        {# named form (columnKinds given): the column's kind decides which options apply, every timestamp is a time
           column, and a column no option changed is passed through as it is. The original call keeps its checks. #}
        {% set kind = columnKinds.get(lookup_key, 'other') if columnKinds is not none else none %}
        {% set is_num = (kind == 'number') if kind is not none else (base_type in numeric_types) %}
        {% set is_text = (kind == 'text') if kind is not none else (base_type == "string") %}
        {% set is_date = (kind == 'date') if kind is not none else (base_type == 'date') %}
        {% set original_expr = col_expr %}

        {# numeric null replacement #}
        {% if is_num and replaceNullForNumericFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ (replaceNullNumericWith | string) ~ ")" %}
        {% endif %}

        {# string rules #}
        {% if is_text %}
            {% if replaceNullTextFields %}
                {% set col_expr = "COALESCE(" ~ col_expr ~ ", '" ~ replaceNullTextWith ~ "')" %}
            {% endif %}
            {% if removeHtmlTags %}
                {% set col_expr = prophecy_basics.dc_html(col_expr) %}
            {% endif %}
            {% if removeInvisibleCharacters %}
                {% set col_expr = prophecy_basics.dc_invisible(col_expr) %}
            {% endif %}
            {% if trimWhiteSpace and kind is none %}
                {% set col_expr = "TRIM(" ~ col_expr ~ ")" %}
            {% endif %}
            {% if removeTabsLineBreaksAndDuplicateWhitespace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'\\s+', ' ')" %}
            {% endif %}
            {% if allWhiteSpace %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'\\s+', '')" %}
            {% endif %}
            {% if cleanLetters and lettersToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('letters', lettersToKeep, '\\s')) %}
            {% elif cleanLetters %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'[A-Za-z]+', '')" %}
            {% endif %}
            {% if cleanPunctuations and punctuationToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('punctuation', punctuationToKeep, '\\s')) %}
            {% elif cleanPunctuations %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'[^a-zA-Z0-9\\s]', '')" %}
            {% endif %}
            {% if cleanNumbers and numbersToKeep != '' %}
                {% set col_expr = prophecy_basics.dc_strip(col_expr, prophecy_basics.dc_keep_pattern('numbers', numbersToKeep, '\\s')) %}
            {% elif cleanNumbers %}
                {% set col_expr = "REGEXP_REPLACE(" ~ col_expr ~ ", r'\\d+', '')" %}
            {% endif %}
            {# named form: trim after Letters / Punctuation / Numbers, which can leave spaces at the edges ("12 Bob 34" -> "Bob") #}
            {% if trimWhiteSpace and kind is not none %}
                {% set col_expr = "TRIM(" ~ col_expr ~ ")" %}
            {% endif %}

            {% if modifyCase == 'makeLowercase' %}
                {% set col_expr = "LOWER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeUppercase' %}
                {% set col_expr = "UPPER(" ~ col_expr ~ ")" %}
            {% elif modifyCase == 'makeTitlecase' %}
                {% set col_expr = "INITCAP(" ~ col_expr ~ ")" %}
            {% endif %}
        {% endif %}

        {# blank text / zero numbers to NULL (named form), after every other text rule #}
        {% if is_text and textBlankToNull %}
            {% set col_expr = "NULLIF(" ~ col_expr ~ ", '')" %}
        {% endif %}
        {% if is_num and numberZeroToNull %}
            {% set col_expr = "NULLIF(" ~ col_expr ~ ", 0)" %}
        {% endif %}

        {# date null replacement #}
        {% if is_date and replaceNullDateFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATE '" ~ replaceNullDateWith ~ "')" %}
        {% endif %}

        {# timestamp / datetime null replacement #}
        {% if kind is none and base_type == 'timestamp' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", TIMESTAMP '" ~ replaceNullTimeWith ~ "')" %}
        {% endif %}
        {% if kind is none and base_type == 'datetime' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", DATETIME '" ~ replaceNullTimeWith ~ "')" %}
        {% endif %}
        {% if kind == 'time' and replaceNullTimeFields %}
            {% set col_expr = "COALESCE(" ~ col_expr ~ ", " ~ prophecy_basics.dc_time_fill(replaceNullTimeWith, dtype, typedSchema) ~ ")" %}
        {% endif %}

        {# BigQuery: FLOAT64, not FLOAT; no parameterized type (NUMERIC(38, 9), STRING(10)) in a CAST #}
        {% set cast_type = prophecy_basics.bigquery__dc_cast_type(dtype) %}
        {# final cast back to original dtype; store override #}
        {% set final_expr = "CAST(" ~ col_expr ~ " AS " ~ cast_type ~ ")" %}
        {# a time column already has its own type (dc_time_fill) #}
        {% if kind == 'time' %}
            {% set final_expr = col_expr %}
        {% endif %}
        {% if kind is none or col_expr != original_expr %}
            {% do override_map.update({ (col_name | upper): final_expr }) %}
        {% endif %}
    {% endfor %}

    {# the cleaned columns' SQL alone, by upper-cased name (dc_null_columns counts them) #}
    {% if expressionsOnly %}
        {{ return(override_map) }}
    {% endif %}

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

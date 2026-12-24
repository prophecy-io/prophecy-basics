{#
  XMLParse Macro Gem
  ==================

  Reads XML stored in a text column and expands it into a structured column you
  can query, using a schema or a sample document—or leaves the table unchanged
  when parsing is disabled.

  Parameters:
    - relation_name (list): Source relation(s).
    - columnName: Column to parse; empty → SELECT *.
    - parsingMethod: 'parseFromSchema' | 'parseFromSampleRecord' | 'none' / empty.
    - sampleRecord: XML sample document; the schema is inferred from it (parseFromSampleRecord).
    - sampleSchema: SQL struct schema string, e.g. 'STRUCT<a: INT, b: STRING>' (parseFromSchema).

  Adapter Support:
    - default__ (from_xml), snowflake__ (PARSE_XML), duckdb__ (pass-through SELECT *)

  Adapter Differences:
    - The outermost XML element is the row; it is not part of the schema. For
      <root><a>1</a></root> the schema is 'STRUCT<a: INT>', not 'STRUCT<root: ...>'.
    - default__ (Databricks) returns a struct. With the default (PERMISSIVE) parsing mode a malformed
      row does not fail the query: its fields are NULL, or its raw text lands in a _corrupt_record
      field if the schema has one.
    - snowflake__ ignores parsingMethod, sampleRecord and sampleSchema, returns PARSE_XML's
      OBJECT, and fails the whole query if any XML value is malformed.

  Depends on schema parameter:
    No

  Macro Call Examples (default__):
    {{ prophecy_basics.XMLParse(['t'], 'xml_col', 'parseFromSchema', '', 'STRUCT<a: INT, b: STRING>') }}
    {{ prophecy_basics.XMLParse(['t'], 'xml_col', 'parseFromSampleRecord', '<root><a>1</a><b>x</b></root>', '') }}
    {{ prophecy_basics.XMLParse(['t'], 'xml_col', 'none', '', '') }}

  CTE Usage Example:
    Macro call (first example above):
      {{ prophecy_basics.XMLParse(['t'], 'xml_col', 'parseFromSchema', '', 'STRUCT<a: INT, b: STRING>') }}

    Resolved query (default__):
      select
          *,
          from_xml(`xml_col`, 'STRUCT<a: INT, b: STRING>') as `xml_col_parsed`
      from t
#}
{% macro XMLParse(relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema) -%}
    {{ return(adapter.dispatch('XMLParse', 'prophecy_basics')(relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema)) }}
{% endmacro %}


{% macro default__XMLParse(
    relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema
) %}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {%- if not columnName or columnName | trim == '' -%}
        select * from {{ relation_list | join(', ') }}

    {%- elif parsingMethod == 'parseFromSchema' and (not sampleSchema or sampleSchema | trim == '') -%}
        select * from {{ relation_list | join(', ') }}

    {%- elif parsingMethod == 'parseFromSampleRecord' and (not sampleRecord or sampleRecord | trim == '') -%}
        select * from {{ relation_list | join(', ') }}

    {%- else -%}
        {%- set quoted_col = "`" ~ columnName ~ "`" -%}
        {%- set alias_col = "`" ~ columnName ~ "_parsed`" -%}

        {%- if parsingMethod == 'parseFromSchema' -%}
            select
                *,
                from_xml({{ quoted_col }}, '{{ sampleSchema | replace("\n", " ") }}') as {{ alias_col }}
            from {{ relation_list | join(', ') }}

        {%- elif parsingMethod == 'parseFromSampleRecord' -%}
            select
                *,
                from_xml({{ quoted_col }}, schema_of_xml('{{ sampleRecord | replace("\n", " ") }}')) as {{ alias_col }}
            from {{ relation_list | join(', ') }}

        {%- elif parsingMethod == 'none' or not parsingMethod -%}
            select * from {{ relation_list | join(', ') }}

        {%- else -%}
            {{ exceptions.raise_compiler_error(
                "Invalid parsingMethod: '" ~ parsingMethod ~ "'. Expected 'parseFromSchema', 'parseFromSampleRecord', or 'none'."
            ) }}
        {%- endif -%}
    {%- endif -%}

{% endmacro %}

{% macro snowflake__XMLParse(
    relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema
) %}

    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}

    {%- if columnName -%}
        select
            *,
            PARSE_XML({{ '"' ~ columnName ~ '"' }}) as {{ '"' ~ columnName ~ '_parsed"' }}
        from {{ relation_list | join(', ') }}
    {%- else -%}
        select * from {{ relation_list | join(', ') }}
    {%- endif -%}

{% endmacro %}

{%- macro duckdb__XMLParse(relation_name,
    columnName,
    parsingMethod,
    sampleRecord,
    sampleSchema) -%}
    {% set relation_list = relation_name if relation_name is iterable and relation_name is not string else [relation_name] %}
    {# Simple XML parsing implementation for DuckDB - returns original data #}
    SELECT * FROM {{ relation_list | join(', ') }}
{%- endmacro -%}
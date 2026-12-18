{#
  A gem's setting is missing or invalid: stop the model when it runs, never while dbt only parses the project.
  dbt (and Fusion) render every model with execute = false to load the project; an error raised then fails the whole
  project, so one unfinished gem would stop every pipeline from running. While parsing, any query will do.
  Use as {{ return(prophecy_basics.gem_config_error('...')) }} so the caller stops rendering.
#}
{% macro gem_config_error(message) -%}
    {%- if execute -%}
        {%- do exceptions.raise_compiler_error(message) -%}
    {%- endif -%}
    {{ return('SELECT 1 AS prophecy_unconfigured_gem') }}
{%- endmacro %}

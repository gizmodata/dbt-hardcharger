{# String/list normalization adapted from dbt-duckdb 1.11.1. #}
{%- macro hardcharger_string_list(raw, field_name) -%}
  {%- if raw is none -%}
    {%- set result = [] -%}
  {%- elif raw is mapping -%}
    {{ exceptions.raise_compiler_error(msg=field_name ~ " must be a list of strings or a string") }}
  {%- elif raw is string -%}
    {%- set result = [raw] -%}
  {%- elif raw is sequence -%}
    {%- set result = raw | list -%}
  {%- else -%}
    {{ exceptions.raise_compiler_error(msg=field_name ~ " must be a list of strings or a string") }}
  {%- endif -%}
  {%- for item in result -%}
    {%- if item is not string or not item.strip() -%}
      {% do exceptions.raise_compiler_error(msg=field_name ~ " list values must be non-empty strings") %}
    {%- endif -%}
  {%- endfor -%}
  {{ return(result) }}
{%- endmacro -%}

{% macro hardcharger_layout_statements(relation, temporary) %}
  {% set statements = [] %}
  {% if temporary or config.get('materialized') not in ['table', 'incremental'] %}
    {{ return(statements) }}
  {% endif %}
  {% for key, alias, clause in [('partitioned_by', 'partition_by', 'partitioned'), ('sorted_by', 'sort_by', 'sorted')] %}
    {% set raw = config.get(key, default=config.get(alias)) %}
    {% if raw is not none %}
      {% set parts = hardcharger_string_list(raw=raw, field_name=key) %}
      {% if not parts %}
        {% do exceptions.raise_compiler_error(msg=key ~ ' requires at least one column') %}
      {% endif %}
      {% if adapter.get_catalog_type(database=relation.database) == 'ducklake' %}
        {% if key == 'sorted_by' %}
          {% set columns = [] %}
          {% for column in parts %}
            {% do columns.append(adapter.quote(identifier=column)) %}
          {% endfor %}
        {% else %}
          {% set columns = parts %}
        {% endif %}
        {% do statements.append('alter table ' ~ relation ~ ' set ' ~ clause ~ ' by (' ~ columns | join(', ') ~ ')') %}
      {% else %}
        {% do adapter.warn_once(msg=key ~ ' applies only to DuckLake tables; ignoring it on ' ~ relation) %}
      {% endif %}
    {% endif %}
  {% endfor %}
  {{ return(statements) }}
{% endmacro %}

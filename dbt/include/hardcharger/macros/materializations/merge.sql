{# Adapted from dbt-duckdb 1.11.1 for Hardcharger's projected incremental writes. #}
{% macro hardcharger_merge_join(unique_key, using_columns, predicates) -%}
    {% if using_columns and not predicates %}
        USING ({{ using_columns | join(', ') }})
    {% else %}
        {% set keys = using_columns or ([unique_key] if unique_key is string else unique_key) or [] %}
        {% set conditions = [] if keys else ['FALSE'] %}
        {% for key in keys %}
            {% do conditions.append('DBT_INTERNAL_SOURCE.' ~ key ~ ' = DBT_INTERNAL_DEST.' ~ key) %}
        {% endfor %}
        ON ({{ (conditions + predicates) | join(') AND (') }})
    {% endif %}
{%- endmacro %}

{% macro hardcharger__get_merge_sql(target, source, unique_key, dest_columns, incremental_predicates=none) -%}
    {%- set predicates = hardcharger_string_list(raw=incremental_predicates, field_name='incremental_predicates') -%}

    {{ hardcharger_validate_merge_config(config=config, target_relation=target) }}

    {%- set sql_header = config.get('sql_header', none) -%}
    {%- set merge_on_using_columns = config.get('merge_on_using_columns', []) -%}
    {%- set merge_update_condition = config.get('merge_update_condition', none) -%}
    {%- set merge_insert_condition = config.get('merge_insert_condition', none) -%}
    {%- set merge_update_columns = config.get('merge_update_columns', []) -%}
    {%- set merge_exclude_columns = config.get('merge_exclude_columns', []) -%}
    {%- set merge_update_set_expressions = config.get('merge_update_set_expressions', {}) -%}
    {%- set merge_returning_columns = config.get('merge_returning_columns', []) -%}

    {%- set merge_clause_defaults = hardcharger_merge_clause_defaults(
        merge_update_condition=merge_update_condition,
        merge_insert_condition=merge_insert_condition,
        merge_update_columns=merge_update_columns,
        merge_exclude_columns=merge_exclude_columns,
        merge_update_set_expressions=merge_update_set_expressions
    ) -%}

    {%- set merge_clauses = config.get('merge_clauses', {}) -%}
    {%- set when_matched_clauses = merge_clauses.get('when_matched', [
        merge_clause_defaults.when_matched_update_explicit
        if (merge_update_columns|length != 0 or merge_exclude_columns|length != 0 or merge_update_set_expressions|length != 0)
        else merge_clause_defaults.when_matched_update_by_name
    ]) -%}

    {%- set when_not_matched_clauses = merge_clauses.get('when_not_matched', [
        merge_clause_defaults.when_not_matched_insert_by_name
    ]) -%}

    {%- for clause in when_matched_clauses + when_not_matched_clauses if clause.get('mode') == 'star' -%}
        {%- if loop.first -%}{%- do hardcharger_check_star_order(target=target, source=source) -%}{%- endif -%}
    {%- endfor -%}

    {{ sql_header if sql_header is not none }}

    MERGE INTO {{ target }} AS DBT_INTERNAL_DEST
        {# Explicit actions may use control fields or source column order. Standard writes
           project writable columns so schema-change policies protect historical columns. #}
        {% if merge_clauses %}
        USING {{ source }} AS DBT_INTERNAL_SOURCE
        {% else %}
        USING (SELECT {{ get_quoted_csv(column_names=dest_columns | map(attribute='name')) }} FROM {{ source }}) AS DBT_INTERNAL_SOURCE
        {% endif %}
        {{ hardcharger_merge_join(unique_key=unique_key, using_columns=merge_on_using_columns, predicates=predicates) }}

    {%- for when_matched in when_matched_clauses if unique_key or merge_on_using_columns or 'when_matched' in merge_clauses %}
    WHEN MATCHED
        {%- if when_matched.get('condition') -%}
            {%- if when_matched.get('condition') is string %} AND {{ when_matched.get('condition') }}
            {%- else %} AND ({{ when_matched.get('condition') | join(') AND (') }})
            {%- endif -%}
        {%- endif %}
    THEN
        {% if when_matched.get('action') == 'update' %}
            {%- if when_matched.get('mode') == 'by_name' -%}
            UPDATE BY NAME
            {%- elif when_matched.get('mode') == 'by_position' -%}
            UPDATE BY POSITION
            {%- elif when_matched.get('mode') == 'star' -%}
            UPDATE SET *
            {%- elif when_matched.get('mode') == 'explicit' -%}
                {%- set include_columns = when_matched.get('update', {}).get('include', []) -%}
                {%- set exclude_columns = when_matched.get('update', {}).get('exclude', []) -%}
                {%- set set_expressions = when_matched.get('update', {}).get('set_expressions', {}) -%}

                {%- set update_columns = get_merge_update_columns(merge_update_columns=include_columns, merge_exclude_columns=exclude_columns, dest_columns=dest_columns) -%}

                {%- set update_columns_after_overrides = [] -%}
                {%- for column in update_columns -%}
                    {%- set unquoted_column = column.replace('"', '').replace("'", "") -%}
                    {%- if unquoted_column not in set_expressions -%}
                    {%- do update_columns_after_overrides.append(column) -%}
                    {%- endif -%}
                {%- endfor -%}

            UPDATE SET
                {% for column, expression in set_expressions.items() -%}
                {{ column }} = {{ expression }}{% if not loop.last or update_columns_after_overrides|length > 0 %}, {% endif %}
                {%- endfor %}
                {%- for column in update_columns_after_overrides -%}
                {{ column }} = DBT_INTERNAL_SOURCE.{{ column }}{% if not loop.last %}, {% endif %}
                {%- endfor %}
            {%- endif -%}

        {%- elif when_matched.get('action') == 'delete' %}
            DELETE
        {%- elif when_matched.get('action') == 'do_nothing' %}
            DO NOTHING
        {%- elif when_matched.get('action') == 'error' %}
            {%- set error_message = (when_matched.get('error_message', '') or '') | replace("'", "''") -%}
            ERROR{% if when_matched.get('error_message') %} '{{ error_message }}'{% endif %}
        {%- endif %}
    {%- endfor %}

    {%- for when_not_matched in when_not_matched_clauses %}
    WHEN NOT MATCHED
        {% if when_not_matched.get('by') %}BY {{ when_not_matched.get('by') | upper }} {% endif %}
        {%- if when_not_matched.get('condition') -%}
            {%- if when_not_matched.get('condition') is string %} AND {{ when_not_matched.get('condition') }}
            {%- else %} AND ({{ when_not_matched.get('condition') | join(') AND (') }})
            {%- endif -%}
        {%- endif %}
    THEN
        {% if when_not_matched.get('action') == 'update' %}
            {%- set set_expressions = when_not_matched.get('set_expressions', {}) -%}

            UPDATE SET
            {% for column, expression in set_expressions.items() -%}
            {{ column }} = {{ expression }}{% if not loop.last %}, {% endif %}
            {%- endfor %}

        {%- elif when_not_matched.get('action') == 'insert' %}
            {%- if when_not_matched.get('mode') == 'by_name' -%}
            INSERT BY NAME
            {%- elif when_not_matched.get('mode') == 'by_position' -%}
            INSERT BY POSITION
            {%- elif when_not_matched.get('mode') == 'star' -%}
            INSERT *
            {%- elif when_not_matched.get('mode') == 'explicit' -%}
            {%- set insert_columns = when_not_matched.get('insert', {}).get('columns', []) -%}
            {%- set insert_values = when_not_matched.get('insert', {}).get('values', []) -%}

            INSERT
                ({{ insert_columns | join(', ') }})
                VALUES ({{ insert_values  | join(', ') }})
            {%- endif -%}
        {%- elif when_not_matched.get('action') == 'delete' %}
            DELETE
        {%- elif when_not_matched.get('action') == 'do_nothing' %}
            DO NOTHING
        {%- elif when_not_matched.get('action') == 'error' %}
            {%- set error_message = (when_not_matched.get('error_message', '') or '') | replace("'", "''") -%}
            ERROR{% if when_not_matched.get('error_message') %} '{{ error_message }}'{% endif %}
        {%- endif %}
    {%- endfor %}

    {%- if merge_returning_columns %}
    RETURNING {{ merge_returning_columns if merge_returning_columns is string else merge_returning_columns | join(', ') }}
    {%- endif %}
{% endmacro %}

{# UPDATE SET * and INSERT * write by position. Refuse them unless each column of the model has the name of the
   table's column in that position: a value never goes into a column of another name. #}
{% macro hardcharger_check_star_order(target, source) -%}
    {%- set names = adapter.get_columns_in_relation(relation=target) | map(attribute='name') | list -%}
    {%- set lowered = names | map('lower') | list -%}
    {%- for column in adapter.get_columns_in_relation(relation=source) -%}
        {%- set name = column.name | lower -%}
        {%- if loop.index0 >= names | length or lowered[loop.index0] != name -%}
            {{ exceptions.raise_compiler_error(msg="merge_clauses: mode 'star' writes by position, but the columns of the model are not those of " ~ target
                ~ ", in its order: '" ~ column.name ~ "' is column " ~ loop.index ~ " of the model and "
                ~ ("column " ~ (lowered.index(name) + 1) ~ " of the table" if name in lowered else "not in the table" ~ (", whose column " ~ loop.index ~ " is '" ~ names[loop.index0] ~ "'" if loop.index0 < names | length else ""))
                ~ ". Use mode 'by_name' to match the columns by name, or give the model the columns of the table: " ~ names | join(', ')) }}
        {%- endif -%}
    {%- endfor -%}
{%- endmacro %}

{% macro hardcharger_merge_clause_defaults(
    merge_update_condition,
    merge_insert_condition,
    merge_update_columns=[],
    merge_exclude_columns=[],
    merge_update_set_expressions={}
) -%}

    {{ return({
        'when_matched_update_by_name': {
            'action': 'update',
            'condition': merge_update_condition,
            'mode': 'by_name'
        },
        'when_not_matched_insert_by_name': {
            'action': 'insert',
            'condition': merge_insert_condition,
            'mode': 'by_name'
        },
        'when_matched_update_explicit': {
            'action': 'update',
            'condition': merge_update_condition,
            'mode': 'explicit',
            'update': {
                'include': merge_update_columns,
                'exclude': merge_exclude_columns,
                'set_expressions': merge_update_set_expressions
            }
        }
    }) }}
{%- endmacro %}

{% materialization table_function, adapter='hardcharger', supported_languages=['sql'] %}
  {% set target = this.incorporate(type='function') %}
  {% set parameters = config.get('parameters', default=[]) %}
  {% if parameters is string %}
    {% set signature = parameters %}
  {% else %}
    {% set signature = hardcharger_string_list(raw=parameters, field_name='parameters') | join(', ') %}
  {% endif %}

  {{ run_hooks(hooks=pre_hooks, inside_transaction=False) }}
  {{ run_hooks(hooks=pre_hooks, inside_transaction=True) }}
  {% call statement(name='main') %}
    create or replace macro {{ target.render() }}({{ signature }}) as table (
      {{ sql }}
    )
  {% endcall %}
  {{ run_hooks(hooks=post_hooks, inside_transaction=True) }}
  {% if config.persist_relation_docs() and model.description %}
    {% call statement(name='comment_table_function') %}
      comment on macro table {{ target }} is {{ hardcharger_escape_comment(comment=model.description) }}
    {% endcall %}
  {% endif %}
  {% do adapter.commit() %}
  {{ run_hooks(hooks=post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target]}) }}
{% endmaterialization %}

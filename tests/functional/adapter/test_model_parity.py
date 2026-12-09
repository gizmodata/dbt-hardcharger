import pytest
from dbt.tests.util import relation_from_name, run_dbt

CHANGE_ROWS = """
{% if is_incremental() %}
select * from (values (1, 15), (2, 5), (3, -1), (4, 12)) as updates(id, amount)
{% else %}
select * from (values (1, 10), (2, 20)) as initial_rows(id, amount)
{% endif %}
"""


class TestIncrementalOptions:
    @pytest.fixture(scope="class")
    @staticmethod
    def models():
        return {
            "conditional.sql": """
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='id',
    merge_on_using_columns=['id'], incremental_predicates='DBT_INTERNAL_DEST.id > 0',
    merge_update_condition='DBT_INTERNAL_SOURCE.amount > DBT_INTERNAL_DEST.amount',
    merge_insert_condition='DBT_INTERNAL_SOURCE.amount > 0',
    merge_update_set_expressions={
        'amount': 'DBT_INTERNAL_DEST.amount + DBT_INTERNAL_SOURCE.amount'},
    merge_returning_columns=['id']) }}
"""
            + CHANGE_ROWS,
            "actions.sql": """
{{ config(materialized='incremental', incremental_strategy='merge', merge_on_using_columns=['id'],
    merge_clauses={
        'when_matched': [
            {'action': 'delete', 'condition': 'DBT_INTERNAL_SOURCE.amount < 10'},
            {'action': 'update', 'mode': 'by_name'}],
        'when_not_matched': [
            {'action': 'insert', 'mode': 'by_name', 'condition': 'DBT_INTERNAL_SOURCE.amount > 0'},
            {'action': 'do_nothing'}]}) }}
"""
            + CHANGE_ROWS,
            "filtered_append.sql": """
{{ config(materialized='incremental', incremental_strategy='append',
          incremental_predicates=['amount > 10', 'id = 4']) }}
"""
            + CHANGE_ROWS,
            "invalid.sql": """
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='id',
          merge_clauses={'when_matched': [{'action':'delete'}]}, merge_insert_condition='true') }}
select 1 as id
""",
        }

    @pytest.mark.parametrize(
        argnames=("name", "expected"),
        argvalues=[
            ("conditional", [(1, 25), (2, 20), (4, 12)]),
            ("actions", [(1, 15), (4, 12)]),
            ("filtered_append", [(1, 10), (2, 20), (4, 12)]),
        ],
    )
    def test_rows_after_second_run(self, project, name, expected):
        run_dbt(args=["run", "--select", name])
        run_dbt(args=["run", "--select", name])
        table = relation_from_name(adapter=project.adapter, name=name)
        assert project.run_sql(sql=f"select * from {table} order by id", fetch="all") == expected

    def test_conflicting_merge_settings(self, project):
        run_dbt(args=["run", "--select", "invalid"])
        failure = run_dbt(args=["run", "--select", "invalid"], expect_pass=False)
        assert "merge_insert_condition" in failure[0].message
        assert "MERGE configuration errors" in failure[0].message


class TestTableFunctions:
    @pytest.fixture(scope="class")
    @staticmethod
    def models():
        return {
            "schema.yml": """
version: 2
models:
  - name: scaled
    description: Scale the input by the supplied factor.
    config:
      persist_docs: {relation: true}
""",
            "numbers.sql": "{{ config(materialized='table_function') }} select 7 as n",
            "scaled.sql": """
{{ config(materialized='table_function', parameters=['factor', 'offset_value']) }}
select factor * n + offset_value as result from {{ ref('numbers') }}()
""",
            "total.sql": "select * from {{ ref('scaled') }}(3, 4)",
        }

    def test_invocation_and_rebuild(self, project):
        run_dbt(args=["run"])
        run_dbt(args=["run"])
        table = relation_from_name(adapter=project.adapter, name="total")
        assert project.run_sql(sql=f"select result from {table}", fetch="one") == (25,)
        comment = project.run_sql(
            sql=f"select comment from duckdb_functions() where database_name='{project.database}' "
            f"and schema_name='{project.test_schema}' and function_name='scaled'",
            fetch="one",
        )
        assert comment == ("Scale the input by the supplied factor.",)

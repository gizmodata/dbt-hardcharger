import pytest
from dbt.tests.util import relation_from_name, run_dbt


class TestExternalSources:
    @pytest.fixture(scope="class")
    @staticmethod
    def root(tmp_path_factory):
        return tmp_path_factory.mktemp(basename="external-sources")

    @pytest.fixture(scope="class")
    @staticmethod
    def models(root):
        return {
            "sources.yml": f"""
version: 2
sources:
  - name: sales
    schema: raw
    meta:
      external_location: >-
        read_parquet('{root}/{{database}}-{{schema}}-{{name}}-{{identifier}}.parquet',
        hive_partitioning=true)
    config:
      loaded_at_field: loaded_at
      freshness:
        error_after: {{count: 1, period: day}}
    tables:
      - name: orders
        identifier: full
      - name: archived
        config:
          meta:
            external_location: "{root}/customer's (archived).parquet"
""",
            "combined.sql": """
select id from {{ source('sales', 'orders') }}
union all
select id from {{ source('sales', 'archived') }}
""",
            "archived_python.py": """
def model(dbt, session):
    dbt.config(materialized="table")
    return dbt.source("sales", "archived")
""",
        }

    def test_compile_run_and_freshness(self, project, root):
        compiled = run_dbt(args=["compile", "--select", "combined"])[0].node.compiled_code
        orders = f"{root}/{project.database}-raw-orders-full.parquet"
        archived = f"{root}/customer''s (archived).parquet"
        assert f"from read_parquet('{orders}', hive_partitioning=true)" in compiled
        assert f"from '{archived}'" in compiled

        for row_id, path in enumerate(iterable=[orders, archived], start=1):
            project.run_sql(
                sql=f"copy (select {row_id} as id, current_timestamp as loaded_at) "
                f"to '{path}' (format parquet)"
            )

        run_dbt(args=["run"])
        combined = relation_from_name(adapter=project.adapter, name="combined")
        assert project.run_sql(sql=f"select id from {combined} order by id", fetch="all") == [
            (1,),
            (2,),
        ]
        python_table = relation_from_name(adapter=project.adapter, name="archived_python")
        assert project.run_sql(sql=f"select id from {python_table}", fetch="all") == [(2,)]

        freshness = run_dbt(args=["source", "freshness", "--select", "source:sales"])
        assert {result.node.name: result.status for result in freshness} == {
            "orders": "pass",
            "archived": "pass",
        }

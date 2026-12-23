import pytest
from dbt.tests.adapter.empty.test_empty import (
    BaseTestEmpty,
    BaseTestEmptyInlineSourceRef,
)
from dbt.tests.util import relation_from_name, run_dbt


class TestEmptyHardcharger(BaseTestEmpty):
    pass


class TestEmptyInlineSourceRefHardcharger(BaseTestEmptyInlineSourceRef):
    pass


class TestEmptyWithSeedsAndAliases:
    @pytest.fixture(scope="class")
    @staticmethod
    def seeds():
        return {"people.csv": "id,name\n1,Ann\n2,Bob\n"}

    @pytest.fixture(scope="class")
    @staticmethod
    def models():
        return {"aliased.sql": "select p.id, p.name from {{ ref('people') }} as p"}

    def _count(self, project, name):
        relation = relation_from_name(adapter=project.adapter, name=name)
        return project.run_sql(sql=f"select count(*) from {relation}", fetch="one")[0]

    def test_empty_loads_no_seed_rows_and_accepts_an_alias(self, project):
        run_dbt(args=["seed"])
        run_dbt(args=["run"])
        assert self._count(project=project, name="people") == 2
        assert self._count(project=project, name="aliased") == 2

        # The seed holds rows here, so only --empty can make the model empty.
        run_dbt(args=["run", "--empty"])
        assert self._count(project=project, name="aliased") == 0

        run_dbt(args=["seed", "--empty"])
        assert self._count(project=project, name="people") == 0

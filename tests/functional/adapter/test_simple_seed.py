import pytest
from dbt.tests.adapter.simple_seed.test_seed import (
    BaseSeedParsing,
    BaseSeedSpecificFormats,
    BaseSeedWithEmptyDelimiter,
    BaseSeedWithWrongDelimiter,
    BaseSimpleSeedEnabledViaConfig,
    BaseTestEmptySeed,
)
from dbt.tests.util import relation_from_name, run_dbt


@pytest.mark.skip(
    reason="DuckDB auto_detect overrides explicit delimiter; test expects syntax error"
)
class TestSeedWithWrongDelimiterHardcharger(BaseSeedWithWrongDelimiter):
    pass


class TestSeedWithEmptyDelimiterHardcharger(BaseSeedWithEmptyDelimiter):
    pass


class TestSimpleSeedEnabledViaConfigHardcharger(BaseSimpleSeedEnabledViaConfig):
    pass


class TestSeedParsingHardcharger(BaseSeedParsing):
    pass


class TestSeedSpecificFormatsHardcharger(BaseSeedSpecificFormats):
    pass


class TestEmptySeedHardcharger(BaseTestEmptySeed):
    pass


class TestSeedRowsWithMissingFields:
    """A short row is filled with NULLs, wherever it is; quoted commas stay in one field."""

    @pytest.fixture(scope="class")
    @staticmethod
    def seeds():
        return {
            "short_rows.csv": 'id,name,note\n1,"Smith, Ann",first\n2,Bob\n3,"Say ""hi""",third\n4\n'
        }

    def test_short_rows(self, project):
        results = run_dbt(args=["seed"])
        assert results[0].status == "success", results[0].message
        relation = relation_from_name(adapter=project.adapter, name="short_rows")
        rows = project.run_sql(
            sql=f"select id, name, note from {relation} order by id", fetch="all"
        )
        assert [tuple(row) for row in rows] == [
            (1, "Smith, Ann", "first"),
            (2, "Bob", None),
            (3, 'Say "hi"', "third"),
            (4, None, None),
        ]

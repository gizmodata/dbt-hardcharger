"""SQL models whose columns come back in another order: every value stays in its column.

The columns that change places are all VARCHAR, so an insert by position would succeed and
scramble them without an error. ``control`` does exactly that, to prove that the test notices.
test_python_incremental_strategies.py has the same for Python models.
"""

import pytest
from dbt.tests.util import relation_from_name, run_dbt

LAKE = "column_order_lake"
STRATEGIES: dict[str, dict] = {
    "append": {"incremental_strategy": "append"},
    "merge": {"incremental_strategy": "merge", "unique_key": "id"},
    "merge_two": {
        "incremental_strategy": "merge",
        "unique_key": "id",
        "merge_update_columns": ["a", "b"],
    },
    "delete_insert": {"incremental_strategy": "delete+insert", "unique_key": "id"},
    "default": {"unique_key": "id"},
    "microbatch": {
        "incremental_strategy": "microbatch",
        "event_time": "ts",
        "begin": "2020-01-01",
        "batch_size": "year",
        "lookback": 0,
    },
}
MODES = ["ignore", "append_new_columns", "sync_all_columns", "fail"]

FIRST = (
    "select i as id, 'A' || i as a, 'B' || i as b, 'C' || i as c, "
    "timestamp '2020-06-01' as ts from range(1, 4) t(i)"
)
#: Rows 2 to 4, changed; the number and the timestamp stay where they were.
SECOND = (
    "select i as id, 'B' || i || '+' as b, {new}'C' || i || '+' as c, 'A' || i || '+' as a, "
    "timestamp '2020-06-01' as ts from range(2, 5) t(i)"
)
CONTRACT = """
models:
  - name: {name}
    config: {{contract: {{enforced: true}}}}
    columns:
      - {{name: id, data_type: bigint}}
      - {{name: a, data_type: varchar}}
      - {{name: b, data_type: varchar}}
      - {{name: c, data_type: varchar}}
      - {{name: ts, data_type: timestamp}}
"""
BY_POSITION = """
{% macro get_incremental_by_position_sql(arg_dict) %}
insert into {{ arg_dict['target_relation'] }} select * from {{ arg_dict['temp_relation'] }}
{% endmacro %}
"""


def row(i: int, plus: str = "") -> tuple:
    return (i, f"A{i}{plus}", f"B{i}{plus}", f"C{i}{plus}")


OLD, NEW = [row(i=i) for i in (1, 2, 3)], [row(i=i, plus="+") for i in (2, 3, 4)]
EXPECTED = {
    "append": sorted(OLD + NEW),
    "merge": [OLD[0], *NEW],
    "merge_two": [OLD[0], (2, "A2+", "B2+", "C2"), (3, "A3+", "B3+", "C3"), NEW[2]],
    "delete_insert": [OLD[0], *NEW],
    "default": [OLD[0], *NEW],
    "microbatch": NEW,  # the batch of 2020 is replaced
}


def incremental(config: dict, new: str = "") -> str:
    args = ", ".join(f"{key}={value!r}" for key, value in config.items())
    second = SECOND.format(new=new)
    return (
        f"{{{{ config(materialized='incremental', {args}) }}}}\n"
        f"{{% if var('second', false) %}}{second}{{% else %}}{FIRST}{{% endif %}}"
    )


class TestColumnOrder:
    @pytest.fixture(scope="class", params=["native", "lake"])
    @staticmethod
    def catalog(request, hardcharger_server, tmp_path_factory):
        if request.param == "native":
            return "dbt"
        directory = tmp_path_factory.mktemp("column-order-lake")
        with hardcharger_server.connect(autocommit=True) as conn, conn.cursor() as cursor:
            cursor.execute(
                operation=f"ATTACH IF NOT EXISTS 'ducklake:{directory}/meta.ducklake' AS {LAKE} "
                f"(DATA_PATH '{directory}/data/')"
            )
        return LAKE

    @pytest.fixture(scope="class")
    @staticmethod
    def dbt_profile_target(hardcharger_server, catalog):
        return hardcharger_server.profile(database=catalog, threads=4)

    @pytest.fixture(scope="class")
    @staticmethod
    def project_root(tmpdir_factory, catalog):
        return tmpdir_factory.mktemp("column-order-project")

    @pytest.fixture(scope="class")
    @staticmethod
    def macros():
        return {"by_position.sql": BY_POSITION}

    @pytest.fixture(scope="class")
    @staticmethod
    def models():
        models = {"control.sql": incremental(config={"incremental_strategy": "by_position"})}
        for strategy, config in STRATEGIES.items():
            for mode in MODES:
                changing = {**config, "on_schema_change": mode}
                models[f"{strategy}__{mode}.sql"] = incremental(config=changing)
                if mode != "fail":
                    models[f"{strategy}__{mode}__wider.sql"] = incremental(
                        config=changing, new="'D' || i as d, "
                    )
        for name, config in (
            ("contracted_incremental", {**STRATEGIES["merge"], "on_schema_change": "fail"}),
            ("contracted_append", {**STRATEGIES["append"], "on_schema_change": "fail"}),
        ):
            models[f"{name}.sql"] = incremental(config=config)
            models[f"{name}.yml"] = CONTRACT.format(name=name)
        models["source_table.sql"] = (
            "{{ config(materialized='table') }}\n"
            f"{{% if var('second', false) %}}{SECOND.format(new='')}"
            f"{{% else %}}{FIRST}{{% endif %}}"
        )
        models["contracted_table.sql"] = models["source_table.sql"]
        models["contracted_table.yml"] = CONTRACT.format(name="contracted_table")
        return models

    @pytest.fixture(scope="class")
    @staticmethod
    def snapshots():
        config = "unique_key='id', strategy='check', check_cols='all'"
        return {
            f"{name}.sql": f"{{% snapshot {name} %}}{{{{ config({config}{more}) }}}}\n"
            "select * from {{ ref('source_table') }}\n{% endsnapshot %}"
            for name, more in (("snap", ""), ("snap_deletes", ", hard_deletes='new_record'"))
        }

    @staticmethod
    def rows(project, name: str, columns: str = "id, a, b, c", where: str = "true") -> list:
        relation = relation_from_name(adapter=project.adapter, name=name)
        return project.run_sql(
            sql=f"select {columns} from {relation} where {where} order by all", fetch="all"
        )

    def test_every_value_stays_in_its_column(self, project):
        window = ["--event-time-start", "2020-01-01", "--event-time-end", "2021-01-01"]
        for extra in ([], ["--vars", "second: true"]):
            results = run_dbt(args=["build", *window, *extra])
            assert len(results) == len(STRATEGIES) * 7 + 7
        scrambled = [(i, f"B{i}+", f"C{i}+", f"A{i}+") for i in (2, 3, 4)]
        assert self.rows(project=project, name="control") == sorted(OLD + scrambled)

        found, want = {}, {}
        for strategy, expected in EXPECTED.items():
            for mode in MODES:
                name = f"{strategy}__{mode}"
                found[name], want[name] = self.rows(project=project, name=name), expected
                if mode == "fail":
                    continue
                name += "__wider"
                columns = "id, a, b, c" if mode == "ignore" else "id, a, b, c, d"
                found[name] = self.rows(project=project, name=name, columns=columns)
                want[name] = expected
                if mode != "ignore":
                    # d is new: only rows inserted, or updated in every column, have it.
                    want[name] = [
                        (*r, f"D{r[0]}" if r[3].endswith("+") else None) for r in expected
                    ]
        for name in ("contracted_incremental", "contracted_append", "contracted_table"):
            found[name] = self.rows(project=project, name=name)
        want["contracted_incremental"] = EXPECTED["merge"]
        want["contracted_append"] = EXPECTED["append"]
        want["contracted_table"] = NEW
        for name, current in (("snap", [OLD[0], *NEW]), ("snap_deletes", [OLD[0], *NEW])):
            found[name] = self.rows(project=project, name=name)
            want[name] = sorted(OLD + NEW + ([OLD[0]] if name == "snap_deletes" else []))
            found[name + " now"] = self.rows(
                project=project, name=name, where="dbt_valid_to is null"
            )
            want[name + " now"] = current
        assert found == want


def star(second: str) -> str:
    actions = {
        "when_matched": [{"action": "update", "mode": "star"}],
        "when_not_matched": [{"action": "insert", "mode": "star"}],
    }
    config = {"incremental_strategy": "merge", "unique_key": "id", "merge_clauses": actions}
    return incremental(config=config).replace(SECOND.format(new=""), second)


class TestStar:
    """merge_clauses with mode star writes by position, as in SQL: right if the model has the
    table's order, else an error."""

    catalog = TestColumnOrder.catalog
    dbt_profile_target = TestColumnOrder.dbt_profile_target

    @pytest.fixture(scope="class")
    @staticmethod
    def project_root(tmpdir_factory, catalog):
        return tmpdir_factory.mktemp("star-order-project")

    @pytest.fixture(scope="class")
    @staticmethod
    def models():
        same = (
            "select i as id, 'A' || i || '+' as A, 'B' || i || '+' as b, 'C' || i || '+' as c, "
            "timestamp '2020-06-01' as ts from range(2, 5) t(i)"
        )
        both = star(second=SECOND.format(new=""))
        update = "{'action': 'update', 'mode': 'star'}"
        insert = "{'action': 'insert', 'mode': 'star'}"
        assert update in both and insert in both
        return {
            "same_order.sql": star(second=same),
            "other_order.sql": both,
            "update_only.sql": both.replace(insert, insert.replace("star", "by_name")),
            "insert_only.sql": both.replace(update, update.replace("star", "by_name")),
            "by_name.sql": both.replace("star", "by_name"),
        }

    def test_star_needs_the_order_of_the_table(self, project):
        run_dbt(args=["run"])
        results = run_dbt(args=["run", "--vars", "second: true"], expect_pass=False)
        failed = {r.node.name: r.message for r in results if r.status != "success"}
        assert set(failed) == {"other_order", "update_only", "insert_only"}
        for message in failed.values():
            assert "'b' is column 2 of the model and column 3 of the table" in message
            assert "Use mode 'by_name'" in message
        for name in ("same_order", "by_name"):
            assert TestColumnOrder.rows(project=project, name=name) == EXPECTED["merge"]
        for name in failed:
            assert TestColumnOrder.rows(project=project, name=name) == OLD


RENAMED = (
    "select i as id, 'A' as a, 'X' as {name}, 'C' as c, now()::timestamp as ts from range(2) t(i)"
)


class TestStarNames:
    """Mode star with a column that the table has under another name, or has more or fewer of. With
    on_schema_change=ignore nothing else would notice."""

    catalog = TestColumnOrder.catalog
    dbt_profile_target = TestColumnOrder.dbt_profile_target

    @pytest.fixture(scope="class")
    @staticmethod
    def project_root(tmpdir_factory, catalog):
        return tmpdir_factory.mktemp("star-names-project")

    @pytest.fixture(scope="class")
    @staticmethod
    def models():
        fewer = "select i as id, 'A' as a, 'X' as b from range(2) t(i)"
        return {
            "renamed.sql": star(second=RENAMED.format(name="other")),
            "fewer.sql": star(second=fewer),
            "more.sql": star(second=RENAMED.format(name="b").replace(" from", ", 1 as more from")),
            "spelling.sql": star(second=RENAMED.format(name="B")),
        }

    def test_star_needs_the_names_of_the_table(self, project):
        run_dbt(args=["run"])
        results = run_dbt(args=["run", "--vars", "second: true"], expect_pass=False)
        failed = {r.node.name: r.message for r in results if r.status != "success"}
        assert "'other' is column 3 of the model and not in the table" in failed.pop("renamed")
        assert "'more' is column 6 of the model and not in the table" in failed.pop("more")
        # DuckDB's own refusal: INSERT * needs a value for every column.
        assert "columns" in failed.pop("fewer")
        assert not failed
        for name in ("renamed", "more", "fewer"):
            assert TestColumnOrder.rows(project=project, name=name) == OLD

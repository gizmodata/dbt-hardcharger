"""file_ingest: which files are loaded, once each; the ledger, bad rows, batches, schema changes."""

import pytest

from tests.functional.file_ingest.support import ALL3, BY_POSITION, CSV, JAN, abc


def test_loads_each_file_once_and_again_when_changed(p):
    p.file("m/a.csv", "h\n1,x\n2,y\n", mtime=JAN)
    p.model(
        "m",
        "s.metadata_filename AS file_name, CAST(s.c1 AS BIGINT) AS id, "
        "s.metadata_file_last_modified AS lm, s.metadata_file_content_key AS k",
        **BY_POSITION,
    )
    p.run()
    assert p.q("select id, lm::varchar, length(k) from @m order by id") == [
        (1, "2026-01-01 00:00:00", 32),
        (2, "2026-01-01 00:00:00", 32),
    ]
    assert p.ledger(
        "m", "rows_loaded, rows_rejected, file_size, last_modified::varchar, parser"
    ) == {"a.csv": (2, 0, 10, "2026-01-01 00:00:00", "fast")}
    p.run()
    assert p.q("select count(*) from @m") == [(2,)]
    p.file("m/b.csv", "h\n3,z\n", mtime=JAN + 60)
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2, 3],)]
    p.file(
        "m/b.csv", "h\n4,z\n", mtime=JAN + 120
    )  # same size, new last_modified: loaded again, as COPY does
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2, 3, 4],)]
    p.run("--full-refresh")
    assert p.q("select list(id order by id) from @m") == [([1, 2, 4],)]
    assert set(p.ledger("m")) == {"a.csv", "b.csv"}


def test_failed_ledger_write_leaves_no_data(p):
    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.run()
    p.file("m/b.csv", "h\n2\n", mtime=JAN + 60)
    # Break only the last statement of the load transaction: the ledger insert.
    p.change_macro(" as event, p.file_name", " as event, error('planted') as x, p.file_name")
    assert "planted" in p.run(ok=False)
    assert p.q("select list(id) from @m") == [([1],)]
    assert set(p.ledger("m")) == {"a.csv"}
    p.restore_macro()
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2],)]


def test_runs_without_new_files_do_not_grow_the_ledger(p):
    def size():  # data files on DuckLake; on native DuckDB, INSERTs (each has its own loaded_at)
        if not p.is_lake:
            return p.q("select count(distinct loaded_at) from @file_ingest_ledger")[0][0]
        return p.q(
            f"select count(data_file) from ducklake_list_files('{p.catalog}', "
            f"'file_ingest_ledger', schema => '{p.schema}')"
        )[0][0]

    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.model("none", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.run("--empty")
    assert size() == 0
    p.run()
    assert size() == 1  # one INSERT for the model that loaded; nothing for the one without files
    for args in ([], [], ["--empty"], []):
        p.run(*args)
    p.run("--full-refresh", "--select", "none")
    assert size() == 1
    p.file("m/b.csv", "h\n2\n", mtime=JAN + 60)
    p.run()
    assert size() == 2
    p.run("--full-refresh", "--empty", "--select", "m")  # emptied: this must be recorded, once
    p.run("--full-refresh", "--empty", "--select", "m")
    assert size() == 3
    p.run()
    assert size() == 4 and p.q("select list(id order by id) from @m") == [([1, 2],)]


@pytest.mark.parametrize("full_refresh", [False, True])
@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
def test_overlapping_runs_of_one_model_load_once(p, on_load_error, full_refresh):
    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION, on_load_error=on_load_error)
    p.run()
    p.q("comment on table @m is 'it''s kept'")
    p.file("m/b.csv", "h\n2\n", mtime=JAN + 60)
    # Another run is in the middle of its load transaction when this one loads the same file.
    other = p.server.connect(autocommit=True)
    cur = other.cursor()
    t = f"{p.catalog}.{p.schema}"
    gen = p.q(f"select max(generation) from @file_ingest_ledger where target = '{p.schema}.m'")[0][
        0
    ]
    cur.execute(f"begin; comment on table {t}.m is 'it''s kept'; insert into {t}.m values (2)")
    cur.execute(
        f"insert into {t}.file_ingest_ledger by name select '{p.schema}.m' as target, '{gen}' "
        "as generation, 'load' as event, "
        "file_name[:-6] || 'b.csv' as file_name, last_modified + interval 1 minute as "
        "last_modified, 4 as file_size, now() at time zone 'UTC' as loaded_at "
        f"from {t}.file_ingest_ledger where target = '{p.schema}.m'"
    )
    # Native DuckDB refuses the second to alter the table, DuckLake the second to commit.
    if not p.is_lake:
        assert "conflict" in p.run(*(["--full-refresh"] if full_refresh else []), ok=False).lower()
        cur.execute("commit")
    else:
        p.run(*(["--full-refresh"] if full_refresh else []))
        with pytest.raises(Exception, match="(?i)conflict"):
            cur.execute("commit")
    cur.close()
    other.close()
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2],)]
    assert set(p.ledger("m")) == {"a.csv", "b.csv"}
    if not full_refresh:
        assert p.q(
            f"select comment from duckdb_tables() where database_name = '{p.catalog}' and "
            f"schema_name = '{p.schema}' and table_name = 'm'"
        ) == [("it's kept",)]


def test_files_that_another_run_loaded_meanwhile_are_not_loaded_again(p):
    """The other run commits between this one's listing and its load: no lock is in the way."""
    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.run()
    p.file("m/b.csv", "h\n2\n", mtime=JAN + 60)
    t = f"{p.catalog}.{p.schema}"
    other = (
        f"begin; insert into {t}.m values (2); insert into {t}.file_ingest_ledger by name "
        "select distinct target, generation, 'load' as event, p.file_name, p.last_modified, "
        "p.size as file_size, 1 as rows_loaded, now() at time zone 'UTC' as loaded_at "
        f"from {t}.file_ingest_ledger, __fi_m_plan as p; commit"
    )
    anchor = "    {#- What the ledger must still say when the batch commits."
    p.change_macro(anchor, f'    {{%- do run_query("{other}") -%}}\n{anchor}')
    assert "another run loaded some of these files meanwhile" in p.run(ok=False)
    p.restore_macro()
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2],)]


def test_a_run_planned_before_a_refresh_does_not_load(p):
    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.run()
    p.file("m/b.csv", "h\n2\n", mtime=JAN + 60)
    # Put another run's refresh between this run's listing and its load transaction.
    anchor = "    {%- if n[0] | int or n[1] | int or (loop.first and prelude) -%}"
    other = (
        f"insert into {p.catalog}.{p.schema}.file_ingest_ledger by name select '{p.schema}.m' "
        "as target, 'newer' as generation, "
        "'start' as event, now() at time zone 'UTC' as loaded_at"
    )
    p.change_macro(anchor, '    {%- do run_query("' + other + '") -%}\n' + anchor)
    assert "another run loaded or refreshed this table" in p.run(ok=False)
    assert p.q("select list(id) from @m") == [([1],)]


def test_eight_models_write_the_ledger_at_once(p):
    for i in range(16):
        for k in range(6):
            p.file(f"m{i}/f{k}.csv", f"h\n{i},{k}\n", mtime=JAN + k)
        p.model(
            f"m{i}",
            "CAST(s.c1 AS BIGINT) AS i, CAST(s.c2 AS BIGINT) AS k",
            **BY_POSITION,
            batch_max_files=2,
        )
    p.run("--threads", "8")
    assert p.q(
        "select count(*), count(distinct target), sum(rows_loaded) from @file_ingest_ledger "
        "where event = 'load'"
    ) == [(96, 16, 96)]
    for i in range(16):
        assert p.q(f"select count(*), sum(k), min(i) from @m{i}") == [(6, 15, i)]


def test_seed_marks_existing_rows_as_loaded(p):
    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.file("m/b.csv", "h\n2\n", mtime=JAN + 60)
    p.model(
        "m",
        "s.metadata_filename AS src_file, s.metadata_file_last_modified AS src_time, "
        "CAST(s.c1 AS BIGINT) AS id",
        **BY_POSITION,
    )
    p.q(f"create schema if not exists {p.catalog}.{p.schema}")
    p.q(
        f"create table @m as select '{(p.location + '/m/a.csv')}' as src_file, timestamp "
        "'2026-01-01 00:00:00' as src_time, 1::bigint as id"
    )
    assert "has rows but no ledger" in p.run(ok=False)
    assert p.q("select count(*) from @m") == [(1,)]
    assert "1 files marked as loaded" in p.dbt("run-operation", "file_ingest_seed")
    assert "already has a ledger, skipped" in p.dbt(
        "run-operation", "file_ingest_seed", "--args", "{models: [m]}"
    )
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2],)]
    p.file("m/a.csv", "h\n9\n", mtime=JAN + 999)
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2, 9],)]


def test_a_seeded_file_loads_again_if_the_table_has_no_times(p):
    p.file("m/a.csv", "h\n1\n", mtime=JAN)
    p.file("m/same.csv", "h\n2\n", mtime=JAN)
    p.file("m/new.csv", "h\n3\n", mtime=JAN)
    p.model("m", "s.metadata_filename AS src_file, CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.q(f"create schema if not exists {p.catalog}.{p.schema}")
    p.q("create table @m (src_file varchar, id bigint)")
    for name, value in (("a", 1), ("same", 2), ("gone", 0)):
        p.q(f"insert into @m values ('{p.location}/m/{name}.csv', {value})")
    said = p.dbt("run-operation", "file_ingest_seed")
    assert "3 files marked as loaded; 2 of the 3 files in the location" in said
    assert "no column with metadata_file_last_modified" in said
    p.run()
    assert p.q("select list(id order by id) from @m") == [([0, 1, 2, 3],)]
    p.file("m/a.csv", "h\n9\n", mtime=JAN + 999)
    p.run()
    p.run()
    assert p.q("select list(id order by id) from @m") == [([0, 1, 2, 3, 9],)]


def test_skip_row_drops_the_whole_row(p):
    p.file(
        "m/a.csv",
        "h\n1,2024-01-02,abc,5\nx,2024-01-02,abc,5\n3,nope,abc,5\n4,2024-01-02,abcdef,5\n5,,,\n6,2024-01-02,abc,1000000\n7,2024-01-02,abc,bad\n",
    )
    p.model(
        "m",
        "s.metadata_filename AS file_name, "
        "regexp_extract(file_name, '([a-z]+)[.]csv$', 1) AS stem, "
        "s.metadata_file_row_number AS n, CAST(s.c1 AS BIGINT) AS id, "
        "STRPTIME(s.c2, '%Y-%m-%d')::DATE AS d, "
        "CAST(NULLIF(TRIM(s.c3), '') AS VARCHAR(3)) AS v, CAST(s.c4 AS DECIMAL(5,2)) AS amount, "
        "TRY_CAST(s.c4 AS DECIMAL(5,2)) AS soft, id + 1 AS next_id, now() AS loaded",
        **BY_POSITION,
    )
    p.run()
    assert p.q(
        "select n, stem, id, d::varchar, v, amount::varchar, next_id from @m order by n"
    ) == [(1, "a", 1, "2024-01-02", "abc", "5.00", 2), (5, "a", 5, None, None, None, 6)]
    assert p.ledger("m") == {"a.csv": (2, 5, "row 2: column id")}
    assert "WARNING: 5 row(s) rejected, 2 loaded" in p.output


def test_a_case_branch_not_taken_does_not_reject(p):
    p.file("m/a.csv", "h\nn,x\ny,7\ny,x\n")
    p.model(
        "m", "s.c1 AS k, CASE WHEN s.c1 = 'y' THEN CAST(s.c2 AS BIGINT) END AS v", **BY_POSITION
    )
    p.run()
    assert p.q("select k, v from @m order by k") == [("n", None), ("y", 7)]
    assert p.ledger("m") == {"a.csv": (2, 1, "row 3: column v")}


@pytest.mark.parametrize(
    "bad, message",
    [
        ("x,abc", "Could not convert string 'x' to INT64"),
        ("1,abcdef", "longer than VARCHAR length 3"),
        ('1,"a"b', "row 1: malformed quoted field"),
    ],
)
def test_abort_loads_nothing_from_any_batch(p, bad, message):
    p.file("m/a.csv", "h\n1,abc\n", mtime=JAN)
    p.file("m/b.csv", f"h\n{bad}\n", mtime=JAN + 60)
    p.model(
        "m",
        "CAST(s.c1 AS BIGINT) AS id, CAST(s.c2 AS VARCHAR(3)) AS v",
        **BY_POSITION,
        on_load_error="abort",
        batch_max_files=1,
    )
    assert message in p.run(ok=False)
    assert p.q(
        "select count(*) from system.information_schema.tables where table_schema = "
        f"'{p.schema}' and table_name = 'm'"
    ) == [(0,)]
    assert p.q("select count(*) from @file_ingest_ledger") == [(0,)]
    p.file("m/b.csv", "h\n2,ab\n", mtime=JAN + 90)
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 2],)]
    assert p.q("select count(*) from @file_ingest_ledger where event = 'load'") == [(2,)]


@pytest.mark.parametrize("batch_files", [1, 9])
@pytest.mark.parametrize("kind", ["csv", "large", "json"])
def test_a_file_replaced_after_the_listing_waits_for_the_next_run(p, kind, batch_files):
    """The ledger must never record the old version for the new version's rows."""
    line = '{"a": "%s"}\n' if kind == "json" else "%s\n"
    p.file("m/a.x", line % "old", mtime=JAN)
    p.file("m/b.x", line % "b", mtime=JAN + 60)
    p.model(
        "m",
        ("s.c1 ->> '$.a'" if kind == "json" else "s.c1") + " AS v",
        file_format={"type": "json"} if kind == "json" else {"type": "csv", "skip_header": 0},
        batch_max_files=batch_files,
        exact_parser_max_mb=0 if kind == "large" else 64,
    )
    anchor = "  {%- set todo = run_query("
    new = '{"a": "newer"}' if kind == "json" else "newer"
    copy = (
        "  {%- do run_query(\"copy (select '"
        + new.replace('"', '\\"')
        + "' as x) to '"
        + p.location
        + "/m/a.x' (format csv, header false, quote '', delimiter '|')\") -%}\n"
    )
    p.change_macro(anchor, copy + anchor)
    p.run()
    assert p.q("select v from @m") == [("b",)] and list(p.ledger("m")) == ["b.x"]
    assert "changed since it was listed" in p.output
    p.restore_macro()
    p.run()
    p.run()
    assert p.q("select v from @m order by v") == [("b",), ("newer",)]
    # A full refresh that has to leave out every file: the ledger's old rows must not count for
    # the new table.
    (p.host / "m/b.x").unlink()
    p.file("m/a.x", line % "again", mtime=JAN + 99)
    p.run()
    p.change_macro(anchor, copy + anchor)
    p.run("--full-refresh")
    assert p.q("select count(*) from @m") == [(0,)]
    p.file("m/a.x", line % "again", mtime=JAN + 99)
    p.restore_macro()
    p.run()
    assert p.q("select v from @m") == [("again",)]


@pytest.mark.parametrize("parser", ["fast", "large", "json_stream"])
def test_row_numbers_do_not_depend_on_preserve_insertion_order(p, parser):
    """Files of several row groups, which threads could interleave."""
    rows = {"a": 400_000, "b": 300_000, "c": 5, "d": 250_000, "e": 130_000, "f": 200_000}
    for name, n in rows.items():
        if parser == "json_stream":  # the first line is not a document by itself
            p.file(
                f"m/{name}.x", '{"n":\n1}\n' + "".join(f'{{"n":{i}}}\n' for i in range(2, n + 1))
            )
        else:
            p.file(f"m/{name}.x", "n\n" + "".join(f"{i}\n" for i in range(1, n + 1)))
    p.model(
        "m",
        "s.metadata_filename AS f, s.metadata_file_row_number AS n, CAST("
        + ("s.c1 ->> '$.n'" if parser == "json_stream" else "s.c1")
        + " AS BIGINT) AS v",
        file_format={"type": "json"} if parser == "json_stream" else CSV,
        match_columns=None if parser == "json_stream" else "position",
        exact_parser_max_mb=0 if parser == "large" else 64,
        pre_hook="set session preserve_insertion_order = false",
    )
    p.run()
    assert p.q("select count(*), count(*) filter (n <> v) from @m") == [(sum(rows.values()), 0)]
    assert set(p.q("select distinct parser from @file_ingest_ledger")) == {(parser,)}


@pytest.mark.parametrize("mode", ["append_new_columns", "sync_all_columns"])
def test_schema_change_keeps_rows(p, mode):
    p.file("m/a.csv", "h\n1,x,\n2,y,\n", mtime=JAN)
    p.model(
        "m",
        "CAST(s.c1 AS INTEGER) AS id, s.c2 AS gone, s.c3 AS empty",
        **BY_POSITION,
        on_schema_change_mode=mode,
    )
    p.run()
    p.file("m/b.csv", "h\n3,z,w\n", mtime=JAN + 60)
    p.model(
        "m", "s.c3 AS added, CAST(s.c1 AS BIGINT) AS id", **BY_POSITION, on_schema_change_mode=mode
    )
    p.run()
    cols = dict(r[:2] for r in p.q("describe @m"))
    assert cols == {
        "id": "BIGINT",
        "gone": "VARCHAR",
        "added": "VARCHAR",
        **({"empty": "VARCHAR"} if mode == "append_new_columns" else {}),
    }
    assert p.q("select id, gone, added from @m order by id") == [
        (1, "x", None),
        (2, "y", None),
        (3, None, "w"),
    ]
    if mode == "sync_all_columns":
        assert (
            'column "gone" is no longer in the model but holds 2 values, so it is kept' in p.output
        )
        p.model(
            "m",
            "s.c3 AS added, CAST(s.c1 AS BIGINT) AS id",
            **BY_POSITION,
            on_schema_change_mode=mode,
            drop_removed_columns=True,
        )
        p.run()
        assert [r[0] for r in p.q("describe @m")] == ["id", "added"]
        assert p.q("select count(*) from @m") == [(3,)]


def test_lossy_type_change_is_refused(p):
    p.file("m/a.csv", "h\n1.5\n", mtime=JAN)
    p.model(
        "m",
        "CAST(s.c1 AS DECIMAL(9,2)) AS v",
        **BY_POSITION,
        on_schema_change_mode="sync_all_columns",
    )
    p.run()
    p.model(
        "m", "CAST(s.c1 AS BIGINT) AS v", **BY_POSITION, on_schema_change_mode="sync_all_columns"
    )
    assert "changes from DECIMAL(9,2) to BIGINT, which would alter 1 stored values" in p.run(
        ok=False
    )
    assert p.q("select v::varchar from @m") == [("1.50",)]
    p.run("--full-refresh")
    assert p.q("select v, typeof(v) from @m") == [(2, "BIGINT")]


@pytest.mark.parametrize("own_rule", [False, True])
def test_ci_mode_loads_only_the_newest_files(p, own_rule):
    for d in range(6):
        p.file(f"m/d{d}.csv", f"h\n{d}\n", mtime=JAN + d * 86400)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION)
    p.model(
        "opted_out", "CAST(s.c1 AS BIGINT) AS id", folder="m", **BY_POSITION, ci_mode_enabled=False
    )
    ci = (
        "{file_ingest_newest_since: '2026-01-03', file_ingest_newest_limit: 2, "
        "file_ingest_fast_parser_min_kb: 0}"
    )
    if own_rule:
        ci = "{testing: true, n: 2, x: 0}"
        (p.dir / "macros/rule.sql").write_text(
            "{% macro file_ingest_newest_files() %}{{ return({'since': '2026-01-03', 'limit': "
            "var('n')} "
            "if var('testing', false) else none) }}{% endmacro %}"
        )
    p.run("--vars", ci)
    assert p.q("select list(id order by id) from @m") == [([4, 5],)]
    assert p.q("select count(*) from @opted_out") == [(6,)]
    p.run("--vars", ci)
    assert p.q("select list(id order by id) from @m") == [([4, 5],)]
    p.run("--vars", ci.replace("2,", "50,"))
    assert p.q("select list(id order by id) from @m") == [([2, 3, 4, 5],)]


@pytest.mark.parametrize(
    "pattern, names",
    [
        ("^.*.csv$", {"x.csv", "2025.csv", "2024.csv", "deep.csv", "foo_1.csv", "foo_x.csv"}),
        ("(2025|2026)/[0-9]{2}/[^/]+.csv$", {"2025.csv"}),
        (".*foo_[0-9].csv", {"foo_1.csv"}),
        ("x.csv", {"x.csv"}),  # the whole relative path, so not a/x.csv
        (
            "foo_.*.csv",
            {"foo_1.csv", "foo_x.csv", "deep.csv"},
        ),  # the literal prefix also covers folders
        ("2025|foo_1.csv", {"foo_1.csv"}),
        ("nothing", set()),
    ],
)
def test_file_pattern(p, pattern, names):
    for path in (
        "x.csv",
        "2025/01/2025.csv",
        "2024/01/2024.csv",
        "foo_1.csv",
        "foo_x.csv",
        "foo_dir/deep.csv",
        "x.txt",
    ):
        p.file(f"m/{path}", "h\n1\n")
    p.model("m", "s.metadata_filename AS f", **BY_POSITION, file_pattern=pattern)
    p.run()
    assert {r[0].rsplit("/", 1)[1] for r in p.q("select f from @m")} == names


def test_backlog_is_batched_and_resumes_after_a_failure(p):
    for i in range(10):
        p.file(f"m/f{i}.csv", f"h\n{i}\n", mtime=JAN + i)
    p.model("m", "CAST(s.c1 AS BIGINT) AS id", **BY_POSITION, batch_max_files=3)
    p.run("--vars", "{file_ingest_max_batches: 2}")
    assert p.q("select list(id order by id) from @m") == [([0, 1, 2, 3, 4, 5],)]
    p.change_macro(
        "insert into {{ target_relation }} by name",
        "{% if batch == 2 %}select error('killed');{% endif %} insert into {{ target_relation "
        "}} by name",
    )
    assert "killed" in p.run(ok=False)
    assert p.q("select max(id), count(*) from @m") == [(8, 9)]
    p.restore_macro()
    p.run()
    assert p.q("select list(id order by id) from @m") == [(list(range(10)),)]
    assert len(p.ledger("m")) == 10


def test_hooks_run_and_bad_config_is_refused(p):
    p.file("m/a.csv", "h\n1\n")
    p.model(
        "m",
        "CAST(s.c1 AS BIGINT) AS id",
        **BY_POSITION,
        pre_hook="SET SESSION TimeZone = 'Asia/Kolkata'",
        post_hook="insert into {{ this }} select 99",
    )
    p.run()
    assert p.q("select list(id order by id) from @m") == [([1, 99],)]
    p.model("m", "s.c1 AS id", match_columns="position", file_format={**CSV, "delimeter": ";"})
    assert "unknown file_format key 'delimeter'" in p.run(ok=False)
    p.model("m", "DISTINCT s.c1 AS id", **BY_POSITION)
    assert "a model must be one SELECT" in p.run(ok=False)


def test_empty_builds_the_table_without_reading_files(p):
    p.file("m/a.csv", "h\n1,2,3\n")
    p.model("m", ALL3, **BY_POSITION)
    p.run("--empty")
    assert abc(p) == [] and p.ledger("m") == {}
    p.run()
    assert abc(p) == [(1, "1", "2", "3")]

"""file_ingest: each file is loaded once, in the version the ledger names, whatever else happens
meanwhile: files replaced, other runs, names that look like patterns, tables with a history."""

import gzip

import pytest

from tests.functional.file_ingest.support import BY_POSITION, CSV, JAN

ID = "s.metadata_filename AS file_name, CAST(s.id AS BIGINT) AS id"
BOTH = pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])


def ids(p) -> list:
    return [row[0] for row in p.q("select id from @m order by id")]


# ------------------------------------------------- files replaced


@BOTH
@pytest.mark.parametrize("kind", ["csv", "csv.gz", "large", "fast", "json", "json.gz", "stream"])
def test_a_file_replaced_before_it_is_read_waits_for_the_next_run(p, kind, on_load_error):
    is_json = "json" in kind or kind == "stream"

    def write(count: int, mtime: int) -> None:
        lines = [f'{{"id":{i}}}' if is_json else str(i) for i in range(1, count + 1)]
        if kind == "stream":  # two documents in a line: for read_json_objects
            lines = ["".join(lines)]
        text = "\n".join(lines if is_json else ["id", *lines]) + "\n"
        name = "m/a." + (kind if "." in kind else "json" if is_json else "csv")
        p.file(name, gzip.compress(text.encode()) if "gz" in kind else text, mtime=mtime)

    write(1, JAN)
    p.file("m/b.json" if is_json else "m/b.csv", '{"id":7}\n' if is_json else "id\n7\n", mtime=JAN)
    p.model(
        "m",
        "CAST(s.c1 ->> '$.id' AS BIGINT) AS id" if is_json else ID,
        file_format={"type": "json"} if is_json else CSV,
        on_load_error=on_load_error,
        fast_parser_min_kb=0 if kind == "fast" else 100,
        **({"exact_parser_max_mb": 0} if kind == "large" else {}),
    )
    p.run(at="new file(s)", action=lambda: write(2, JAN + 100))
    assert ids(p) == [7] and "changed" in p.output
    p.run()
    assert ids(p) == [1, 2, 7]
    p.run()
    assert ids(p) == [1, 2, 7]


# ------------------------------------------------- overlapping runs


@BOTH
@pytest.mark.parametrize("other", [[], ["--full-refresh"]])
@pytest.mark.parametrize("before", ["rows", "no rows", "nothing"])
def test_overlapping_runs_lose_and_repeat_nothing(p, before, other, on_load_error):
    p.model("m", ID, file_format=CSV, on_load_error=on_load_error, batch_max_files=1)
    expected = [2, 3, 4]
    if before != "nothing":
        p.file("m/a.csv", "id\n1\n" if before == "rows" else "id\n", mtime=JAN)
        p.run()
        expected = [1, 2, 3, 4] if before == "rows" else expected
    p.file("m/b.csv", "id\n2\n", mtime=JAN + 1)
    p.file("m/c.csv", "id\n3\n", mtime=JAN + 2)

    def meanwhile() -> None:
        p.file("m/d.csv", "id\n4\n", mtime=JAN + 3)
        p.run_apart(*other)

    # Either run may fail, but must not leave a file recorded whose rows are gone.
    try:
        p.run("--full-refresh", at="batch 1/", action=meanwhile)
    except AssertionError:
        assert "Error in model m" in p.output and "no message" not in p.output
    p.run()
    assert ids(p) == expected
    p.run()
    assert ids(p) == expected


# ------------------------------------------------- tables with a history


@pytest.mark.parametrize("files", [True, False])
@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
def test_a_refresh_is_the_newest_generation_whatever_the_clock_says(p, on_load_error, files):
    """An overlapping run can commit after the refresh began, so with a later time."""
    p.file("m/a.csv", "id\n1\n", mtime=JAN)
    p.model("m", "CAST(s.id AS INT) AS id", file_format=CSV, on_load_error=on_load_error)
    p.run()
    p.q("update @file_ingest_ledger set loaded_at = loaded_at + interval 1 day")
    if files:
        p.file("m/b.csv", "id\n2\n")
    else:
        (p.host / "m/a.csv").unlink()
    p.run("--full-refresh")
    p.file("m/a.csv", "id\n1\n", mtime=JAN)  # if it was gone, the table has no row of it
    p.file("m/c.csv", "id\n3\n")
    p.run()
    p.run()
    assert ids(p) == ([1, 2, 3] if files else [1, 3])


def test_seed_refuses_names_that_are_not_those_of_the_files(p):
    p.file("m/a.csv", "id\n1\n", mtime=JAN)
    p.model("m", "parse_filename(s.metadata_filename) AS file_name, s.id AS id", file_format=CSV)
    p.q("create schema if not exists @".rstrip("@") + f"{p.catalog}.{p.schema}")
    p.q("create table @m as select 'a.csv' as file_name, '1' as id")
    p.dbt("run-operation", "file_ingest_seed", ok=False)
    assert p.q("select count(*) from @file_ingest_ledger where event = 'seed'") == [(0,)]
    p.run(ok=False)  # still guarded
    p.model("m", "s.metadata_filename AS file_name, s.id AS id", file_format=CSV)
    p.q(f"update @m set file_name = '{str(p.host).lstrip('/')}/m/a.csv'")
    p.q(f"update @m set file_name = '{p.host}/m/a.csv'")
    p.dbt("run-operation", "file_ingest_seed")
    p.run()
    assert p.q("select count(*) from @m") == [(1,)]


def test_rows_that_the_ledger_does_not_explain_stop_the_model(p):
    p.file("m/a.csv", "other\n1\n", mtime=JAN)
    p.model("m", "s.metadata_filename AS file_name, s.id AS id, s.x AS x", file_format=CSV)
    p.run()
    assert p.q("select count(*) from @m") == [(0,)] and len(p.rejects()) == 1
    p.q("insert into @m values ('history.csv', '1', 'x')")
    p.file("m/a.csv", "id,x\n1,x\n", mtime=JAN + 1)
    assert "has rows but no ledger rows" in p.run(ok=False)
    assert p.q("select count(*) from @m") == [(1,)]


# ------------------------------------------------- names


def test_the_location_is_a_name_and_not_a_pattern(p):
    for folder in ("d[1]", "d1", "e*", "e2", "f?", "f3"):
        p.file(f"{folder}/a.csv", f"id\n{folder[1:].strip('[]') if folder[1:].isdigit() else 9}\n")
    p.file("d[1]/sub/b.csv", "id\n8\n")
    for name, folder in (("m", "d[1]"), ("m2", "e*"), ("m3", "f?")):
        p.model(name, ID, folder=folder, file_format=CSV)
    p.model("m4", ID, folder="d[1]", file_format=CSV, list_glob="s*/*.csv")
    p.model("m5", ID, folder="d[1]", file_format=CSV, file_pattern="a.*")
    p.run()
    found = [[r[0] for r in p.q(f"select id from @{m} order by id")] for m in ("m", "m2", "m3")]
    assert found == [[8, 9], [9], [9]]
    assert p.q("select id from @m4") == [(8,)] and p.q("select id from @m5") == [(9,)]


@pytest.mark.parametrize(
    "pattern, files",
    [
        (r"x[(]a|y[)].*", ["x(a", "y).csv"]),
        (r"x(a|b)[.]csv", ["xa.csv", "xb.csv"]),
        (r"x[|]a.*|z.*", ["x|a.csv", "z.csv"]),
        (r"x\|a.*", ["x|a.csv"]),
        (r"(x|z).*", ["xa.csv", "x(a", "xb.csv", "x|a.csv", "z.csv"]),
        (r"xx?a.*", ["xa.csv"]),
        (r"x(a|(b|c))[.]csv|y.*", ["xa.csv", "xb.csv", "y).csv"]),
        (r"\Qx|a\E.*", ["x|a.csv"]),
        (r"z.csv", ["z.csv"]),
    ],
)
def test_file_pattern_never_misses_a_file(p, pattern, files):
    names = ["xa.csv", "x(a", "xb.csv", "x|a.csv", "y).csv", "z.csv"]
    for name in names:
        p.file(f"m/{name}", "h\n1\n")
    p.model("m", "s.metadata_filename AS f, s.c1 AS a", file_pattern=pattern, **BY_POSITION)
    p.run()
    assert sorted(r[0].rsplit("/", 1)[1] for r in p.q("select f from @m")) == sorted(
        n for n in names if n in files
    )

"""file_ingest: ordinary files and models that a parser's or a macro's detail once made fail."""

import gzip

import pytest

from tests.functional.file_ingest.conftest import Project
from tests.functional.file_ingest.support import BY_POSITION, CSV, JAN, PARSERS


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
@pytest.mark.parametrize("nl", ["\n", "\r\n"])
@pytest.mark.parametrize("wide", [False, True])
def test_blank_lines_when_only_the_first_column_is_read(p, wide, nl, on_load_error):
    header, end = ("id,a,b", ",x,y") if wide else ("id", "")
    rows = [f"customer{i:06}{end}" for i in range(12000)]
    files = {
        "plain": (1, [header, *rows, ""]),
        "last": (1, [header, *rows, "", "", ""]),
        "above": (2, ["", header, *rows, ""]),
        "title": (3, ["Report", "", header, *rows, "", ""]),
    }
    for name, (skip, lines) in files.items():
        p.file(f"{name}/a.csv", nl.join(lines))
        for by, column in (("name", "s.id"), ("position", "s.c1")):
            p.model(
                f"{name}_{by}",
                f"{column} AS id",
                folder=name,
                file_format={**CSV, "skip_header": skip},
                match_columns=by,
                on_load_error=on_load_error,
            )
    p.run()
    for name in files:
        for by in ("name", "position"):
            ledger = p.ledger(f"{name}_{by}", "rows_loaded, rows_rejected, parser")
            # A header of one name says nothing about the width of the rows.
            parser = "fast" if wide or by == "position" else "exact"
            assert ledger == {"a.csv": (12000, 0, parser)}


def test_rejected_files_do_not_keep_the_others_waiting(p):
    for i in range(3):
        p.file(f"m/bad{i}.csv", "other,stuff\n1,2\n", mtime=JAN + i)
    for i in range(5):
        p.file(f"m/good{i}.csv", f"id,name\n{i},x\n", mtime=JAN + 10 + i)
    p.model("m", "s.id AS id", file_format=CSV, batch_max_files=2, max_batches=1)
    loaded = []
    for _ in range(5):
        p.run()
        loaded.append(p.q("select count(*) from @m")[0][0])
    assert loaded == [0, 1, 3, 5, 5]
    for i in range(2):  # corrected: new files, and first in line
        p.file(f"m/bad{i}.csv", "id,name\n9,x\n", mtime=JAN + 90 + i)
    p.run()
    assert p.q("select count(*) from @m") == [(7,)]


@pytest.mark.parametrize("tail", [" -- the stage", "\n-- the end", "\n/* end */", " -- it's (open"])
def test_a_comment_at_the_end_of_a_model(p, tail):
    p.file("m/a.csv", "id\n1\n")
    p.model("m", "s.id AS id", file_format=CSV)
    path = p.dir / "models/m.sql"
    path.write_text(data=path.read_text().rstrip("\n") + tail)
    p.run()
    p.run("--full-refresh")
    assert p.q("select * from @m") == [("1",)]


@pytest.mark.parametrize("shape", ["lines", "document", "documents over lines"])
def test_json_that_is_not_utf8(p, shape):
    good, bad = '{"id":1,"x":"a"}', '{"id":2,"x":"é"}'
    text = {
        "lines": f"{good}\n{bad}\n",
        "document": bad.replace(",", ",\n"),
        "documents over lines": f'{good}\n{{\n "id":2,"x":"é"\n}}\n',
    }[shape]
    n_good = 0 if shape == "document" else 1
    p.file("m/a.json", text.encode(encoding="latin-1"))
    select = "CAST(s.c1 ->> '$.id' AS INT) AS id, s.c1 ->> '$.x' AS x"
    p.model("m", select, file_format={"type": "json"})
    p.run()
    assert p.q("select * from @m") == [(1, "a")] * n_good
    ((loaded, rejected, error),) = p.ledger("m").values()
    assert (loaded, rejected) == (n_good, 1) and "invalid UTF-8" in error
    for option, want in {
        ("encoding", "iso-8859-1"): "é",
        ("replace_invalid_characters", True): "\ufffd",
    }.items():
        p.model("m", select, file_format={"type": "json", option[0]: option[1]})
        p.run("--full-refresh")
        assert p.q("select x from @m where id = 2") == [(want,)]


@pytest.mark.parametrize("reader", PARSERS)
def test_a_row_of_several_megabytes(p, reader):
    rows = [f"{i},n\n" for i in range(20)]
    value = "x," + "line\n" * 700_000  # one record over many lines
    p.file("m/a.csv", "id,name\n" + "".join(rows) + f'20,"{value}"\n' + "".join(rows * 1000))
    parser = {"exact": {"fast_parser_min_kb": 10**6}}.get(reader, PARSERS[reader])
    p.model("m", "s.id AS id, length(s.name) AS n", file_format=CSV, **parser)
    p.run()
    assert p.ledger("m", "rows_loaded, rows_rejected, parser") == {"a.csv": (20021, 0, reader)}
    assert p.q("select n from @m where id = '20'") == [(len(value),)]


@pytest.mark.parametrize(
    "name",
    [
        "ΠΕΛΑΤΗΣ",
        "πελατης",
        "İl",
        "Straße",
        "ÉTÉ",
        "name\u00a0",
        "\u3000name\u2003",
        "name\x1f",
        "Ⱥ",
    ],
)
def test_names_are_compared_alike_in_the_model_and_in_the_file(p, name):
    p.file("m/a.csv", f"id,{name},city\n1,a,b\n")
    listed = ["id", name, "city"]
    p.model("m", f's.id AS id, s."{name}" AS name', file_format=CSV)
    p.model("listed", "s.c2 AS name", folder="m", file_format=CSV, header_columns=listed)
    p.run()
    assert p.q("select name from @m union all select name from @listed") == [("a",)] * 2


@pytest.mark.parametrize("skip", [0, 1])
@pytest.mark.parametrize("reader", ["exact", "large"])
def test_row_numbers_count_records_and_not_blank_lines(p, reader, skip):
    p.file("m/a.csv", "id\n" * skip + "\n1\n\n\n2\nx\n\n3\n")
    p.model(
        "m",
        "s.metadata_file_row_number AS n, CAST(s.c1 AS INT) AS id",
        file_format={**CSV, "skip_header": skip},
        match_columns="position",
        **PARSERS[reader],
    )
    p.run()
    assert p.q("select * from @m order by n") == [(1, 1), (2, 2), (4, 3)]
    ((error,),) = p.ledger("m", "first_error").values()
    assert error.startswith("row 3:")


def test_json_row_numbers_count_documents_and_not_blank_lines(p):
    p.file("m/a.json", '{"id":1}\n\n\n{"id":2}\n')
    select = "s.metadata_file_row_number AS n, s.c1 ->> '$.id' AS id"
    p.model("m", select, file_format={"type": "json"})
    p.run()
    assert p.q("select * from @m order by n") == [(1, "1"), (2, "2")]


@pytest.mark.parametrize("reader", PARSERS)
def test_many_header_layouts_in_one_batch(p, reader):
    for i in range(300):
        before, between = [f"x{j}" for j in range(i // 25)], [f"y{j}" for j in range(i % 25)]
        header = ",".join([*before, "id", *between, "name"])
        row = ",".join(["0"] * len(before) + [str(i)] + ["0"] * len(between) + ["n"])
        p.file(f"m/{i}.csv", f"{header}\n{row}\n")
    p.model("m", "CAST(s.id AS INT) AS id, s.name AS name", file_format=CSV, **PARSERS[reader])
    p.run()
    totals = "count(*), count(distinct id), max(id), count(*) filter (name = 'n')"
    assert p.q(f"select {totals} from @m") == [(300, 300, 299, 300)]


@pytest.mark.parametrize("skip", [1, 2])
def test_a_batch_of_many_compressed_files(p, skip):
    """Each file's header is read by a reader of its own, and each of those takes its buffer at
    once: 32 MB by default, more in total than the server has."""
    for i in range(1000):
        text = "a report\n" * (skip - 1) + f"id,name\n{i},n\n"
        p.file(f"m/{i}.csv.gz", gzip.compress(text.encode()))
    p.model("m", "CAST(s.id AS INT) AS id", file_format={**CSV, "skip_header": skip})
    p.run()
    assert p.q("select count(*), count(distinct id) from @m") == [(1000, 1000)]


def test_a_project_leaves_no_adapter_behind(hardcharger_server, tmp_path):
    """dbt keeps one adapter per process: the next test class would get this one, with its
    schema."""
    from dbt.adapters.factory import FACTORY

    from tests.conftest import DATABASE

    project = Project(server=hardcharger_server, directory=tmp_path, catalog=DATABASE)
    project.file("m/a.csv", "id\n1\n")
    project.model("m", "s.id AS id", **{**BY_POSITION, "match_columns": "name"})
    project.run()
    project.close()
    assert not FACTORY.adapters

"""file_ingest: header_repeats, the columns that a file may have more than once. The first one is
read, and only while all of them have the same value."""

import csv
import gzip
import io
import random

import pytest

from tests.functional.file_ingest.support import CSV, JAN, PARSERS

READERS = [*PARSERS, "gz"]
REPEATS = {"header_repeats": ["total", "Total  Date"]}
LISTED = {"header_columns": ["id", "total", "total date", "tax", "tax date", "city"]}
START = "parse_filename(s.metadata_filename).split('.')[1] AS f, s.metadata_file_row_number AS n, "
BY_NAME = START + 's.id AS id, s.total AS total, s."Total Date" AS day, s.city AS city'
BY_NUMBER = START + "s.c1 AS id, s.c2 AS total, s.c3 AS day, s.c6 AS city"
MIXED = START + 's.c1 AS id, s.total AS total, s."total date" AS day, s.city AS city'
STAGE = ["id", "total", "total date", "city"]
REASON = "the file has the column 'total' more than once, with different values"


def put(p, name: str, text: str, reader: str = "", **kwargs) -> None:
    gz = reader == "gz"
    data = text.encode()
    p.file(f"m/{name}.csv" + ".gz" * gz, gzip.compress(data) if gz else data, **kwargs)


def model(p, select: str, reader: str = "exact", *, skip: int = 1, trim: bool = True, **config):
    file_format = {**CSV, "skip_header": skip, "trim_space": trim}
    p.model("m", select, **{"file_format": file_format, **PARSERS.get(reader, {}), **config})


def rows(p) -> list:
    return p.q("select f, n, id, total, day, city from @m order by f, n")


STYLES = {
    "name": (BY_NAME, {}),
    "number": (BY_NUMBER, LISTED),
    "mixed": (MIXED, LISTED),
}
#: once: without copies; the others have them side by side and apart, with other columns between.
FILES = {
    "apart": "id,total,total date,tax,tax date,TOTAL,Total Date,city\n"
    '1,"5.0",d1,7,d2,5.0 , d1,rome\n2,,d3,7,d2,"",d3,oslo\n',
    "first": "total,total date,tax,tax date,id,total,total date,city\n5,d,7,e,3,5,d,bern\n",
    "once": "id,total,total date,tax,tax date,city\n4,6,d4,7,d2,lima\n",
    "one": "city,total,id,total,total\nkyiv,8,5,8,8\n",
}


@pytest.mark.parametrize("style", STYLES)
@pytest.mark.parametrize("reader", READERS)
def test_the_first_of_equal_copies_is_read(p, reader, style):
    for i, (name, text) in enumerate(FILES.items()):
        put(p, name, text, reader, mtime=JAN + i)
    select, config = STYLES[style]
    model(p, select, reader, **REPEATS, **config)
    p.run()
    assert not p.rejects()
    assert rows(p) == [
        ("apart", 1, "1", "5.0", "d1", "rome"),
        ("apart", 2, "2", None, "d3", "oslo"),
        ("first", 1, "3", "5", "d", "bern"),
        ("once", 1, "4", "6", "d4", "lima"),
        ("one", 1, "5", "8", None, "kyiv"),
    ]
    layouts = {k.split(".")[0]: v[0] for k, v in p.ledger("m", "layout").items()}
    assert "repeated: total, total date" in layouts["apart"]
    assert "repeated" not in layouts["once"]
    parsers = {row[0] for row in p.ledger("m", "parser").values()}
    assert parsers == {"large" if reader == "gz" else reader} or reader == "fast"


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
@pytest.mark.parametrize("style", STYLES)
@pytest.mark.parametrize("reader", READERS)
def test_copies_that_differ_reject_the_row(p, reader, style, on_load_error):
    top = "id,total,total date,tax,tax date,total,total date,city\n"
    good = "1,5,d,7,e,5,d,rome\n"
    bad = [
        "2,secret,d,7,e,6,d,rome\n",
        "3,secret,d,7,e,,d,rome\n",
        "4,,d,7,e,secret,d,rome\n",
        "5,5,d,7,e,5,secret,rome\n",
    ]
    put(p, "good", top + good, reader, mtime=JAN)
    put(p, "bad", top + "".join(bad) + "6,5,d,7,e,5,d,oslo\n", reader, mtime=JAN + 1)
    select, config = STYLES[style]
    model(p, select, reader, on_load_error=on_load_error, **REPEATS, **config)
    p.run(ok=on_load_error == "skip_row")
    if on_load_error == "abort":
        assert f"row 1: {REASON}" in p.output
    else:
        assert rows(p) == [("bad", 5, "6", "5", "d", "oslo"), ("good", 1, "1", "5", "d", "rome")]
        ledger = p.ledger("m", "rows_loaded, rows_rejected, first_error")
        assert next(v for k, v in ledger.items() if k.startswith("bad")) == (
            1,
            4,
            f"row 1: {REASON}",
        )
    assert "secret" not in p.output


def test_the_reason_names_the_column_that_differs(p):
    put(p, "a", "id,total,total date,total,total date,city\n1,5,d,5,e,rome\n")
    model(p, BY_NAME, **REPEATS)
    p.run()
    ((_, _, error),) = p.ledger("m").values()
    assert error == f"row 1: {REASON.replace('total', 'total date')}"


@pytest.mark.parametrize("reader", READERS)
def test_a_short_row_has_no_second_copy(p, reader):
    """Its first value can't be checked."""
    put(p, "a", "id,total,total date,city,total\n1,5,d,rome,5\n2,5,d,rome\n3,,d,rome\n", reader)
    model(p, BY_NAME, reader, **REPEATS)
    p.run()
    assert [(row[2], row[3]) for row in rows(p)] == [("1", "5"), ("3", None)]
    assert p.q("select rows_rejected from @file_ingest_ledger where event = 'load'") == [(1,)]


def test_only_the_named_columns_may_be_repeated(p):
    put(p, "a", "id,total,total date,city,city\n1,5,d,rome,rome\n", mtime=JAN)
    put(p, "b", "id,total,total,total date,city\n2,5,5,d,rome\n", mtime=JAN + 1)
    model(p, BY_NAME, header_repeats="total")
    p.run()
    assert p.rejects() == [("a.csv", "header has 'city' 2 times instead of 1")]
    assert [row[2] for row in rows(p)] == ["2"]
    model(p, BY_NAME)
    p.run("--full-refresh")
    assert p.rejects()[1:] == [
        ("a.csv", "header has 'city' 2 times instead of 1"),
        ("b.csv", "header has 'total' 2 times instead of 1"),
    ]


@pytest.mark.parametrize("reader", READERS)
def test_a_missing_column_next_to_copies(p, reader):
    """The place of a missing column is looked for next to every copy of its neighbours."""
    config = {"header_columns": ["id", "tax", "tax date", "city", "total", "total date", "zip"]}
    select = START + "s.c1 AS id, s.c5 AS total, s.c6 AS day, s.c4 AS city"
    files = {
        # city belongs between tax date and total; extra is after all of it.
        "a": "id,total,total date,tax,tax date,total,total date,zip,extra\n1,5,d,7,e,5,d,z,x\n",
        # extra follows the first pair, not the place of city.
        "b": "id,total,total date,extra,tax,tax date,total,total date,zip\n2,5,d,x,7,e,5,d,z\n",
        # Here it is in the place of city.
        "c": "id,total,total date,tax,tax date,extra,total,total date,zip\n3,5,d,7,e,x,5,d,z\n",
        # Neither column is there.
        "d": "id,tax,tax date,city,zip\n4,7,e,rome,z\n",
        "e": "note,id,total,tax,tax date,city,total,zip\nx,5,5,7,e,rome,5,z\n",
    }
    for i, (name, text) in enumerate(files.items()):
        put(p, name, text, reader, mtime=JAN + i)
    model(p, select, reader, **REPEATS, **config, header_ignore=["note"])
    p.run()
    assert rows(p) == [
        ("a", 1, "1", "5", "d", None),
        ("b", 1, "2", "5", "d", None),
        ("d", 1, "4", None, None, "rome"),
        ("e", 1, "5", "5", None, "rome"),
    ]
    ((name, reason),) = p.rejects()
    assert (
        name.startswith("c.") and "lacks 'city' and has an unknown 'extra' in its place" in reason
    )
    assert not any("reordered" in (row[0] or "") for row in p.ledger("m", "layout").values())


def test_the_place_of_a_missing_column_after_copies(p):
    """x is where city should be: after the first copy of total, and before tax."""
    put(p, "a", "id,total,x,total,tax\n1,5,v,5,7\n")
    put(p, "b", "id,total,total,tax,x\n2,5,5,7,v\n")
    config = {"header_columns": ["id", "total", "city", "tax"], "header_repeats": ["total"]}
    model(p, "s.c1 AS id, s.c3 AS city", **config)
    p.run()
    assert [name for name, _ in p.rejects()] == ["a.csv"]
    assert p.q("select * from @m") == [("2", None)]


@pytest.mark.parametrize("reader", READERS)
def test_a_listed_name_may_be_there_twice_or_once(p, reader):
    """A model that reads both by number goes on doing so; both are the first copy."""
    put(p, "a", "id,total,tax,total\n1,5,7,5\n", reader, mtime=JAN)
    put(p, "b", "id,total,tax\n2,6,7\n", reader, mtime=JAN + 1)
    put(p, "c", "total,id,total,total,tax\n8,3,8,8,7\n", reader, mtime=JAN + 2)
    put(p, "d", "id,total,tax,total\n4,5,7,6\n", reader, mtime=JAN + 3)
    put(p, "e", "id,tax\n5,7\n", reader, mtime=JAN + 4)
    model(
        p,
        "s.c1 AS id, s.c2 AS one, s.c4 AS two",
        reader,
        header_columns=["id", "total", "tax", "total"],
        header_repeats=["total"],
    )
    p.run()
    assert not p.rejects()
    want = [("1", "5", "5"), ("2", "6", "6"), ("3", "8", "8"), ("5", None, None)]
    assert p.q("select * from @m order by id") == want


@pytest.mark.parametrize("reader", READERS)
def test_copies_under_a_header_of_several_lines_and_other_names(p, reader):
    """An alias of the column is one more copy of it, as it counts as the same name elsewhere."""
    top = 'A title, "\nid,"to\n tal",total date,tax,"to\ntal",amount,city,\n'
    put(p, "a", top + '1,5,d,7,5,"5",rome,\n2,5,d,7,5,6,rome,\n', reader)
    config = {
        "header_columns": ["id", ["to tal", "amount"], "total date", "tax", "city"],
        "header_repeats": ["To Tal"],
        "header_ignore": [""],
    }
    select = START + "s.c1 AS id, s.amount AS total, s.c3 AS day, s.city AS city"
    model(p, select, reader, skip=2, **config)
    p.run()
    assert not p.rejects() and rows(p) == [("a", 1, "1", "5", "d", "rome")]
    ((_, bad, error),) = p.ledger("m").values()
    assert bad == 1 and "row 2: the file has the column 'to tal' more than once" in error


@pytest.mark.parametrize("reader", READERS)
def test_values_are_compared_as_they_are_loaded(p, reader):
    text = "id,total,total date,city,total\n1,x ,d,rome,x\n2,NULL,d,rome,\n3,X,d,rome,x\n"
    put(p, "a", text, reader)
    for trim, want in ((True, ["1", "2"]), (False, ["2"])):
        file_format = {**CSV, "null_if": ["", "NULL"], "trim_space": trim}
        model(p, BY_NAME, reader, file_format=file_format, **REPEATS)
        p.run("--full-refresh")
        assert [row[2] for row in rows(p)] == want


def test_files_with_the_same_order_but_other_copies(p):
    """Both files read c1 to c3 from the same fields, but only one has something to compare."""
    config = {"header_columns": ["id", "total", "city"], "header_repeats": ["total"]}
    for parser in PARSERS:
        put(p, "a", "id,total,city\n1,5,rome\n", mtime=JAN)
        put(p, "b", "id,total,city,total\n2,5,rome,6\n3,5,rome,5\n", mtime=JAN + 1)
        put(p, "c", "id,total,city,x,total\n4,5,rome,6,5\n5,5,rome,5,6\n", mtime=JAN + 2)
        model(p, "s.c1 AS id, s.c2 AS total", parser, **config)
        p.run("--full-refresh")
        assert p.q("select id from @m order by id") == [("1",), ("3",), ("4",)]


def test_copies_in_row_layouts_and_files_without_a_header(p):
    config = {
        "row_layouts": [["id", "total", "city", "total"], ["id", "total", "total", "city", "x"]],
        "headerless_layout": ["id", "total", "city", "total"],
        "header_repeats": ["total"],
    }
    put(p, "a", "id,total,city\n1,5,a\n2,5,b,5\n3,5,c,6\n4,5,5,d,x\n5,5,6,e,x\n", mtime=JAN)
    put(p, "b", "6,5,f,5\n7,5,g,6\n8,5,h\n", mtime=JAN + 1)
    put(p, "c", "total,city,id,total,y,z\n5,i,9,5,,\n5,j,10,6,,\n11,5,k,5\n", mtime=JAN + 2)
    model(p, "s.id AS id, s.total AS total, s.city AS city", **config)
    p.run()
    assert not p.rejects()
    got = p.q("select id, total, city from @m order by id::int")
    assert got == [(i, "5", c) for i, c in (("1", "a"), ("2", "b"), ("4", "d"), ("6", "f"))] + [
        ("9", "5", "i"),
        ("11", "5", "k"),
    ]


def test_random_headers_with_copies(p):
    """Any order and number of copies: a row is loaded exactly if they are all the same."""
    rng, want, bad = random.Random(5), set(), 0
    values = ["", "x", "y", "a,b", "l\nb"]
    for i in range(80):
        names = ["id", "city"] + ["total"] * rng.randrange(1, 4) + ["total date"] * rng.randrange(4)
        names += [f"other {k}" for k in range(rng.randrange(4))] if "total date" in names else []
        rng.shuffle(names)
        lines = [names]
        for n in range(rng.choice([1, 5, 30])):
            row = {name: rng.choice(values) for name in {*names, "total date"}} | {"id": f"{i}-{n}"}
            lines.append([rng.choice(values) if rng.random() < 0.03 else row[x] for x in names])
            lines[-1][names.index("id")] = row["id"]
            copies = [{v for v, x in zip(lines[-1], names) if x == y} for y in STAGE]
            if max(map(len, copies)) > 1:
                bad += 1
            else:
                first = [next(iter(c), None) or None for c in copies]
                want.add((f"{i:02}", n + 1, *first))
        buffer = io.StringIO()
        csv.writer(buffer, lineterminator=rng.choice(["\n", "\r\n"])).writerows(lines)
        for reader in READERS:
            data = buffer.getvalue().encode()
            gz = reader == "gz"
            p.file(f"{reader}/{i:02}.csv" + ".gz" * gz, gzip.compress(data) if gz else data)
    file_format = {**CSV, "trim_space": False}
    for reader in READERS:
        p.model(reader, BY_NAME, file_format=file_format, **REPEATS, **PARSERS.get(reader, {}))
    p.run()
    for reader in READERS:
        assert not p.rejects(reader)
        assert set(p.q(f"select f, n, id, total, day, city from @{reader}")) == want, reader
        assert sum(row[0] for row in p.ledger(reader, "rows_rejected").values()) == bad > 20


@pytest.mark.parametrize(
    "select, config, message",
    [
        (BY_NAME, {"header_repeats": ["totl"]}, "header_repeats has 'totl', which the model"),
        (BY_NUMBER, {**LISTED, "header_repeats": ["x"]}, "'x', which header_columns does not"),
        (BY_NAME, {"header_repeats": {"total": 2}}, "header_repeats is a list"),
        ("s.c1 AS id", {"match_columns": "position", **REPEATS}, "need the names of the columns"),
    ],
)
def test_a_wrong_setting_is_an_error(p, select, config, message):
    put(p, "a", FILES["once"])
    model(p, select, **config)
    assert message in p.run(ok=False)

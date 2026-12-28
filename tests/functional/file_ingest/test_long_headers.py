"""file_ingest: a header record that spans lines, as names have line breaks. By name the header
is one record, however many lines it has; by position a wrong skip_header is not silent."""

import csv
import gzip
import io
import random

import pytest

from tests.functional.file_ingest.support import JAN, PARSERS

TSV = {"type": "csv", "delimiter": "\t", "skip_header": 1, "quote": '"', "null_if": ""}
READERS = [*PARSERS, "gz"]
SELECT = (
    "right(s.metadata_filename, 8) AS f, s.metadata_file_row_number AS n, s.id AS id, "
    's."Order to delivery working days" AS days, s."Note" AS note'
)
LONG = "Order to delivery\n working\tdays"


def tsv(*rows: list, end: str = "\n") -> str:
    """Tab-separated text, with every value in quotes that needs them."""
    buffer = io.StringIO()
    csv.writer(buffer, delimiter="\t", lineterminator=end).writerows(rows)
    return buffer.getvalue()


def put(p, name: str, text: str | bytes, reader: str, **kwargs) -> None:
    data = text if isinstance(text, bytes) else text.encode()
    p.file(
        f"m/{name}" + (".gz" if reader == "gz" else ""),
        gzip.compress(data) if reader == "gz" else data,
        **kwargs,
    )


@pytest.mark.parametrize("listed", [True, False])
@pytest.mark.parametrize("reader", READERS)
def test_a_header_of_several_lines_is_one_record(p, reader, listed):
    many = [f"extra {i}\nof\r\n{i}" for i in range(12)]
    files = {
        "one": tsv(["ID", "order to  delivery working days", "note"], [1, "a", "x"]),
        "two": tsv(["id", LONG, "Note"], [2, "b", "x"], [3, "c", "y\nz"]),
        "wide": tsv([*many, "note", LONG, " ID\n", ""], [*many, "x", "d", 4, ""]),
        "crlf": tsv(["id", LONG, "Note"], [5, "e", "x"], [6, "f", "y"], end="\r\n"),
        "bom": "\ufeff" + tsv([LONG, "id", "Note"], ["g", 7, "x"], ["h", 8, "y"], end="\r\n"),
        "only": tsv(["id", LONG, "Note"]),
        "open": tsv(["id", LONG, "Note"], [9, "i", "x"]).rstrip("\n"),
    }
    for i, (name, text) in enumerate(files.items()):
        put(p, f"{name}.csv", text, reader, mtime=JAN + i)
    columns = {"header_columns": ["id", LONG, "NOTE"], "header_ignore": [""]} if listed else {}
    select = "s.c1 AS id, s.c2 AS days, s.c3 AS note" if listed else SELECT.split("AS n, ")[1]
    start = "parse_filename(s.metadata_filename) AS f, s.metadata_file_row_number AS n, "
    p.model("m", start + select, file_format=TSV, **columns, **PARSERS.get(reader, {}))
    p.run()
    assert not p.rejects()
    got = p.q("select split_part(f, '.', 1), n, id, days, note from @m order by id")
    assert got == [
        ("one", 1, "1", "a", "x"),
        ("two", 1, "2", "b", "x"),
        ("two", 2, "3", "c", "y\nz"),
        ("wide", 1, "4", "d", "x"),
        ("crlf", 1, "5", "e", "x"),
        ("crlf", 2, "6", "f", "y"),
        ("bom", 1, "7", "g", "x"),
        ("bom", 2, "8", "h", "y"),
        ("open", 1, "9", "i", "x"),
    ]


@pytest.mark.parametrize("reader", READERS)
def test_names_that_become_equal_are_repeated_names(p, reader):
    put(
        p,
        "a.csv",
        tsv(["id", LONG, "order to delivery working\ndays", "note"], [1, 2, 3, 4]),
        reader,
    )
    put(p, "b.csv", tsv(["id", LONG, "other\nname", "other name", "note"], [5, 6, 7, 8, 9]), reader)
    p.model("m", SELECT, file_format=TSV, **PARSERS.get(reader, {}))
    p.run()
    ((name, reason),) = p.rejects()
    assert name.startswith("a.csv") and "2 times instead of 1" in reason
    assert p.q("select id, days, note from @m") == [("5", "6", "9")]


@pytest.mark.parametrize("reader", READERS)
def test_lines_above_a_long_header(p, reader):
    body = tsv(["id", LONG, "note"], [1, "a", "x"], [2, "b", "y"])
    put(p, "a.csv", "A report\nof January\n" + body, reader)
    p.model("m", SELECT, file_format={**TSV, "skip_header": 3}, **PARSERS.get(reader, {}))
    p.run()
    assert p.q("select id, days, note from @m order by id") == [("1", "a", "x"), ("2", "b", "y")]


@pytest.mark.parametrize("skip", [2, 3, 4, 5])
@pytest.mark.parametrize("reader", READERS)
def test_by_name_a_skip_header_that_is_not_the_first_line_of_the_header(p, reader, skip):
    """Never the rest of a header, whose names would be one field off."""
    header = ["first\nname", LONG, "id", "note\n"]
    put(p, "a.csv", tsv(header, *[[i, i, i, i] for i in range(9)]), reader)
    p.model("m", SELECT, file_format={**TSV, "skip_header": skip}, **PARSERS.get(reader, {}))
    p.run()
    assert p.q("select count(*) from @m") == [(0,)] and len(p.rejects()) == 1


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
@pytest.mark.parametrize("skip", [1, 2, 3, 4])
@pytest.mark.parametrize("reader", READERS)
def test_by_position_a_wrong_skip_header_is_not_silent(p, reader, skip, on_load_error):
    header = ["id", LONG, "note\n(free text)"]  # 3 lines
    put(p, "a.csv", tsv(header, *[[i, i, i] for i in range(9)]), reader)
    p.model(
        "m",
        "s.c1 AS id",
        file_format={**TSV, "skip_header": skip},
        match_columns="position",
        on_load_error=on_load_error,
        **PARSERS.get(reader, {}),
    )
    right = skip == 3
    p.run(ok=right or on_load_error == "skip_row")
    if right:
        assert p.q("select count(*) from @m") == [(9,)]
    elif on_load_error == "skip_row":
        ((_, reason),) = p.rejects()
        assert p.q("select count(*) from @m") == [(0,)] and "by name" in reason


def test_by_position_titles_are_no_header(p):
    """Lines that may be skipped as before: titles, also with quotes and line breaks."""
    p.file("m/a.csv", '"A report\nof January"\t\t\nid\tb\tnote\n1\t2\t3\n')
    p.file("m/b.csv", 'A 5" pipe\n"unclosed\nid\tb\tnote\n1\t2\t3\n')
    fmt = {**TSV, "skip_header": 3}
    p.model("m", "s.c1 AS id", file_format=fmt, match_columns="position")
    p.run()
    assert p.q("select id from @m") == [("1",), ("1",)] and not p.rejects()


def test_header_search_finds_a_long_header(p):
    long = tsv(["id", LONG, "note"], [1, "a", "x"])
    p.file("m/a.csv", "A report\n\n" + long)
    p.file("m/b.csv", long)
    p.model("m", SELECT, file_format=TSV, header_search=5)
    p.run()
    assert not p.rejects() and p.q("select id, days, note from @m") == [("1", "a", "x")] * 2


@pytest.mark.parametrize("end", ["\n", "\r\n"])
def test_random_long_headers_match_pythons_csv_reader(p, end):
    rng, want = random.Random(4), set()
    values = ["", "x", "two w", 'say "hi"', "a\tb", "l\nb", "é", "5' 6"]
    for i in range(60):
        names = [f"extra{rng.choice([' ', chr(10), chr(9)])}{k}" for k in range(rng.randrange(9))]
        names += ["id", rng.choice([LONG, "order to delivery working days"]), "no\nte"]
        rng.shuffle(names)
        rows = [[rng.choice(values) for _ in names] for _ in range(rng.choice([0, 1, 5, 40]))]
        for n, row in enumerate(rows):
            row[names.index("id")] = f"{i}-{n}"
        text = tsv(names + [""] * (i % 2), *[row + [""] * (i % 2) for row in rows], end=end)
        for reader in READERS:
            name = f"{reader}/{i:03}.csv" + (".gz" if reader == "gz" else "")
            p.file(name, gzip.compress(text.encode()) if reader == "gz" else text)
        at = [names.index("id"), [n.startswith("order") or n == LONG for n in names].index(True)]
        at.append(names.index("no\nte"))
        want |= {(i, n + 1, *(row[a] or None for a in at)) for n, row in enumerate(rows)}
    select = SELECT.replace('"Note"', '"no te"').replace(
        "right(s.metadata_filename, 8)",
        "CAST(left(parse_filename(s.metadata_filename), 3) AS INTEGER)",
    )
    for reader in READERS:
        p.model(reader, select, file_format=TSV, **PARSERS.get(reader, {}))
    p.run()
    for reader in READERS:
        assert not p.rejects(reader)
        assert set(p.q(f"select * from @{reader}")) == want, reader

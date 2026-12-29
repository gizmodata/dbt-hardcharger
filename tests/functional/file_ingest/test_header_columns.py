"""file_ingest: columns matched by header name through header_columns."""

import csv
import gzip
import io
import random
import re

import pytest

from tests.functional.file_ingest.support import ALL3, BY_POSITION, CSV, JAN, abc

HEADER = {"file_format": CSV, "header_columns": ["id", "name", "city", "zip"]}
ABCD = ALL3 + ", s.c4 AS d"
REJECTED = {
    "none": (
        "1,anna,rome,00100\n2,ben,oslo,0150\n",
        "unrecognised header: it has 0 of 4 expected names",
    ),
    "few": ("id,foo,bar,baz\n1,x,y,z\n", "unrecognised header: it has 1 of 4 expected names"),
    "blank": ("\n1,x,y,z\n", "unrecognised header: it has 0 of 4 expected names"),
    "quote": ('id,"na"me,city,zip\n1,x,y,z\n', "unrecognised header: it has 0 of 4 expected names"),
    "twice": ("id,name,name,city,zip\n1,x,y,z,z\n", "header has 'name' 2 times instead of 1"),
    "renamed": (
        "id,name,city,postcode\n1,x,y,z\n",
        "header lacks 'zip' and has an unknown 'postcode' in its place: if it was renamed, "
        "add the new name as an alias "
        "in header_columns, else add it to header_ignore",
    ),
    "moved": (
        "zip,new,city,id\n1,x,y,z\n",
        "header lacks 'name' and has an unknown 'new' in its place: if it was renamed, add "
        "the new name as an alias "
        "in header_columns, else add it to header_ignore",
    ),
}
LAYOUTS = [
    ["id", "name", "city", "zip"],
    ["id", "new", "name", "city", "zip"],
    ["zip", "id", "name"],
]


@pytest.mark.parametrize("parser", ["exact", "fast", "large"])
def test_a_batch_that_mixes_layouts(p, parser):
    p.file("m/a.csv", "id,name,city,zip\n1,n1,c1,z1\n", mtime=JAN)
    p.file("m/b.csv", '\ufeff"ID", Name ,extra,city,zip\r\n2,n2,e2,c2,z2\r\n', mtime=JAN + 1)
    p.file("m/c.csv", "id,city,zip\n3,c3,z3\n3,c3\n3,c3,z3,wide\n", mtime=JAN + 2)
    p.file("m/d.csv", 'zip,id,city,name\n4,n4\nz4,4,"c\n4",n4\n', mtime=JAN + 3)
    p.file("m/e.csv", "id,name,city,zip,new\n5,n5,c5,z5,x\n", mtime=JAN + 4)
    p.file("m/f.csv.gz", gzip.compress(b"id,name,zip\n6,n6,z6\n"), mtime=JAN + 5)
    p.file("m/g.csv", "id,name\n", mtime=JAN + 6)
    p.file("m/h.csv", "id,name,city,zip\n8,n8\n", mtime=JAN + 7)
    p.model(
        "m",
        ABCD,
        **HEADER,
        fast_parser_min_kb=100 if parser == "exact" else 0,
        exact_parser_max_mb=0 if parser == "large" else 64,
    )
    p.run()
    assert p.q(
        "select parse_filename(file_name)[1], n, a, b, c, d from @m order by file_name, n"
    ) == [
        ("a", 1, "1", "n1", "c1", "z1"),
        ("b", 1, "2", "n2", "c2", "z2"),
        ("c", 1, "3", None, "c3", "z3"),
        ("c", 2, "3", None, "c3", None),
        ("c", 3, "3", None, "c3", "z3"),
        ("d", 1, "n4", None, None, "4"),
        ("d", 2, "4", "n4", "c\n4", "z4"),
        ("e", 1, "5", "n5", "c5", "z5"),
        ("f", 1, "6", "n6", None, "z6"),
        ("h", 1, "8", "n8", None, None),
    ]
    # DuckDB's strict reader can't tell how wide a row is; the others say so when it differs from
    # the header.
    layouts = {k: v[0] for k, v in p.ledger("m", "layout").items()}
    odd = (
        {
            "c.csv": "; also rows of 2, 4 fields",
            "d.csv": "; also rows of 2 fields",
            "h.csv": "; also rows of 2 fields",
        }
        if parser != "large"
        else {}
    )
    assert ("4 row(s) in 3 file(s) are not as wide as their header" in p.output) is bool(odd)
    assert all(layouts[k].endswith(v) for k, v in odd.items())
    assert {k: v.removesuffix(odd.get(k, "")) for k, v in layouts.items()} == {
        "a.csv": "expected",
        "b.csv": "5 columns; extra: extra",
        "c.csv": "3 columns; missing: name",
        "d.csv": "4 columns; reordered",
        "e.csv": "5 columns; extra: new",
        "f.csv.gz": "3 columns; missing: city",
        "g.csv": "2 columns; missing: city, zip",
        "h.csv": "expected",
    }
    assert {k: v[0] for k, v in p.ledger("m", "parser").items()} == {
        f"{k}.csv" + ".gz" * (k == "f"): "large"
        if k == "f"
        else "exact"
        if k in "cdh" and parser == "fast"
        else parser
        for k in "abcdefgh"
    }
    assert (
        "WARNING: header of m/b.csv" not in p.output
        and p.output.count("Extra columns are not loaded") == 2
        and p.output.count("Missing columns are NULL") == 3
    )
    # A later run with another new layout, and the same again: nothing twice.
    p.file("m/i.csv", "id,name,city,other,zip\n9,n9,c9,o9,z9\n", mtime=JAN + 8)
    p.run()
    p.run()
    assert p.q("select b, c, d from @m where a = '9'") == [("n9", "c9", "z9")] and p.q(
        "select count(*) from @m"
    ) == [(11,)]


@pytest.mark.parametrize("large", [False, True])
def test_a_header_that_is_not_certain_rejects_the_file(p, large):
    for name, (text, _) in REJECTED.items():
        p.file(f"m/{name}.csv", text, mtime=JAN)
    p.file("m/good.csv", "id,name,city,zip\n7,x,y,z\n", mtime=JAN + 1)
    p.model("m", ABCD, **HEADER, exact_parser_max_mb=0 if large else 64)
    p.run()
    # A blank line can't be told from a missing one in a file DuckDB's reader takes: also rejected.
    assert abc(p) == [(1, "7", "x", "y")]
    assert dict(p.rejects()) == {f"{k}.csv": v[1] for k, v in REJECTED.items()}
    assert "not loaded, and tried again by the next run" in p.output and "anna" not in p.output
    before = p.q("select count(*) from @file_ingest_ledger")
    p.run()
    assert (
        "unrecognised header" in p.output
        and p.q("select count(*) from @file_ingest_ledger") == before
    )
    # The model learns the new name: the file loads by itself.
    p.model(
        "m",
        ABCD,
        **{**HEADER, "header_columns": ["id", "name", "city", ["zip", "PostCode"]]},
        header_ignore=["new"],
        exact_parser_max_mb=0 if large else 64,
    )
    p.run()
    assert p.q("select parse_filename(file_name), a, b, c, d from @m order by 1") == [
        ("good.csv", "7", "x", "y", "z"),
        ("moved.csv", "z", None, "y", "1"),
        ("renamed.csv", "1", "x", "y", "z"),
    ]
    assert p.ledger("m", "layout")["renamed.csv"] == ("4 columns; renamed: zip as postcode",)
    # By position is possible, but only when asked for.
    p.model(
        "m", ABCD, **HEADER, on_header_mismatch="position", exact_parser_max_mb=0 if large else 64
    )
    p.run()
    assert p.q("select n, a, b, c, d from @m where contains(file_name, 'none')") == [
        (1, "2", "ben", "oslo", "0150")
    ]
    assert p.q("select a, b, c, d from @m where contains(file_name, 'twice')") == [
        ("1", "x", "y", "z")
    ]
    assert p.ledger("m", "layout")["twice.csv"] == (
        "by position; header has 'name' 2 times instead of 1",
    )
    assert {r[0] for r in p.q("select distinct parse_filename(file_name) from @m")} == {
        "good.csv",
        *[f"{k}.csv" for k in REJECTED],
    }
    assert "WARNING" in p.output


def test_header_rules_that_need_more_than_one_name(p):
    fmt = {**CSV, "skip_header": 3}
    p.file(
        "m/same.csv", "report\n\nid,note,note,zip\n1,a,b,c\n", mtime=JAN
    )  # a name the model expects twice
    p.file("m/wide.csv", "report\n\nid,x,note,note,zip\n2,x,a,b,c\n", mtime=JAN + 1)
    p.file("m/one.csv", "report\n\nid,note,zip\n3,a,b\n", mtime=JAN + 2)
    p.file("m/both.csv", "report\n\nid,note,note,zip,postcode\n4,a,b,c,d\n", mtime=JAN + 3)
    p.model("m", ABCD, file_format=fmt, header_columns=["id", "note", "note", ["zip", "postcode"]])
    p.run()
    assert p.q("select a, b, c, d from @m order by a") == [
        ("1", "a", "b", "c"),
        ("2", "a", "b", "c"),
    ]
    assert p.rejects() == [
        ("both.csv", "header has 'zip' or 'postcode' 2 times instead of 1"),
        ("one.csv", "header has 'note' 1 times instead of 2"),
    ]


def test_header_rules_look_only_at_columns_the_model_reads(p):
    """c1 and c4 are read; c5 was appended to the list when the files got a new column in the
    middle."""
    p.file("m/a.csv", "id,note,note,zip\n1,x,y,z\n", mtime=JAN)
    p.file("m/b.csv", "id,new,note,zip\n2,n,x,z\n", mtime=JAN + 1)
    p.file("m/c.csv", "zip,foo,id\nz,x,3\n", mtime=JAN + 2)
    p.model(
        "m",
        "s.metadata_file_row_number AS n, s.c1 AS a, s.c4 AS b, s.c5 AS c",
        file_format=CSV,
        header_columns=["id", "note", "note", "zip", "new"],
    )
    p.run()
    assert p.q("select a, b, c from @m order by a") == [("1", "z", None), ("2", "z", "n")]
    assert {k: v[0] for k, v in p.ledger("m", "layout").items()} == {
        "a.csv": "4 columns; missing: new",
        "b.csv": "4 columns; reordered",
        "c.csv": None,
    }
    assert p.rejects()[0][1].startswith("header lacks 'new' and has an unknown 'foo' in its place")


def test_rejected_headers_with_abort_and_full_refresh(p):
    p.file("m/a.csv", "id,name,city,zip\n1,x,y,z\n", mtime=JAN)
    p.model("m", ABCD, **HEADER)
    p.run()
    p.file("m/b.csv", "id,name,city,zap\n2,x,y,z\n", mtime=JAN + 1)
    p.model("m", ABCD, **HEADER, on_load_error="abort")
    p.run(ok=False)
    assert "m/b.csv: header lacks 'zip'" in p.output and abc(p) == [(1, "1", "x", "y")]
    # A refresh in which no file can be loaded: empty table, and the old generation no longer
    # counts.
    (p.host / "m/a.csv").unlink()
    p.model("m", ABCD, **HEADER)
    p.run("--full-refresh")
    assert abc(p) == [] and len(p.rejects()) == 1
    p.run()
    p.file("m/a.csv", "id,name,city,zip\n1,x,y,z\n", mtime=JAN)
    p.run()
    assert abc(p) == [(1, "1", "x", "y")]


@pytest.mark.parametrize("hook", [False, True])
def test_a_ledger_from_an_older_version_gets_the_layout_column(p, hook):
    p.file("m/a.csv", "id,name,city,zip\n1,x,y,z\n", mtime=JAN)
    p.model("m", ABCD, **BY_POSITION)
    p.run()
    p.q("alter table @file_ingest_ledger drop column layout")
    p.settings(on_run_start=[])
    p.file("m/b.csv", "id,name,city,zip\n2,x,y,z\n", mtime=JAN + 1)
    p.run()  # without header_columns nothing needs it
    assert p.q(
        "select count(*) from (describe @file_ingest_ledger) where column_name = 'layout'"
    ) == [(0,)]
    if hook:
        p.settings(on_run_start=["{{ file_ingest_setup() }}"])
    p.model("m", ABCD, **HEADER)
    p.file("m/c.csv", "id,zip,name,city\n3,z,x,y\n", mtime=JAN + 2)
    p.run()
    assert abc(p, order="a") == [(1, "1", "x", "y"), (1, "2", "x", "y"), (1, "3", "x", "y")]
    assert {k: v[0] for k, v in p.ledger("m", "layout").items()} == {
        "a.csv": None,
        "b.csv": None,
        "c.csv": "4 columns; reordered",
    }


@pytest.mark.parametrize(
    "config, message",
    [
        ({"header_columns": ["id", "name"]}, "the model reads c4, but header_columns names only 2"),
        (
            {"header_columns": ["id", ["name", "zip"], "city", "zip"]},
            "uses the name 'zip' for two different columns",
        ),
        ({"header_columns": "id"}, "header_columns is a list"),
        ({"header_columns": ["id", "name", "city", ""]}, "empty name at position 4"),
        (
            {"header_columns": ["id", "name", "city", "zip"], "header_ignore": ["City"]},
            "'City' is in header_ignore, but header_columns has it",
        ),
        (
            {"header_columns": ["id", "name", "city", "zip"], "on_header_mismatch": "guess"},
            "must be reject or position",
        ),
        (
            {"header_ignore": ["x"]},
            "need the names of the columns: in the SELECT, or in header_columns",
        ),
        (
            {"header_columns": ["id", "name", "city", "zip"], "row_layouts": ["id", "name"]},
            "row_layouts is a list of layouts",
        ),
        (
            {"header_search": 3},
            "need the names of the columns: in the SELECT, or in header_columns",
        ),
        (
            {"headerless_layout": ["id"]},
            "need the names of the columns: in the SELECT, or in header_columns",
        ),
        (
            {"header_columns": ["id", "name", "city", "zip"], "header_search": "3"},
            "header_search is the number of lines",
        ),
        (
            {"header_columns": ["id", "name", "city", "zip"], "headerless_layout": "id"},
            "headerless_layout is a list of column names",
        ),
        (
            {
                "header_columns": ["id", "name", "city", "zip"],
                "headerless_layout": ["id", "id", "name"],
            },
            "headerless_layout: header has 'id' 2 times",
        ),
        (
            {
                "header_columns": ["id", "name", "city", "zip"],
                "row_layouts": [["id", "zip"], ["name", "id"]],
            },
            "two of the row_layouts have 2 columns",
        ),
        (
            {
                "header_columns": ["id", "name", "city", "zip"],
                "row_layouts": [["id", "zip", "zip"]],
            },
            "with 3 columns: header has 'zip' 2 times instead of 1",
        ),
        (
            {"header_columns": ["id", "name", "city", "zip"], "file_format": {"type": "csv"}},
            "skip_header of 1 or more",
        ),
    ],
)
def test_bad_header_config(p, config, message):
    p.model("m", ABCD, **{"file_format": CSV, **config})
    p.run(ok=False)
    assert message in p.output


@pytest.mark.parametrize("min_kb", [0, 100])
def test_header_search_finds_a_header_below_other_lines(p, min_kb):
    p.file("m/a.csv", "id,name,city,zip\n1,n,c,z\n", mtime=JAN)
    p.file(
        "m/b.csv",
        'A report,A report,A report,A report\nid,name,city,zip\n2,n,c,z\n3,"two\nlines",c,z\n',
        mtime=JAN + 1,
    )
    p.file(
        "m/c.csv", "\ufeffA report\r\n\r\nZIP,id,name,city\r\nz,4,n,c\r\n", mtime=JAN + 2
    )  # another order too
    p.file("m/d.csv", b"caf\xe9\nid,name,city,zip\n5,n,c,z\n", mtime=JAN + 3)
    p.file("m/e.csv", "x\nx\nx\nid,name,city,zip\n6,n,c,z\n", mtime=JAN + 4)  # line 4: too far down
    p.file(
        "m/f.csv", "id,name,city,zip\nid,name,city,zip\n7,n,c,z\n", mtime=JAN + 5
    )  # where skip_header says: not searched
    p.file("m/g.csv", "A report\n", mtime=JAN + 6)
    p.model(
        "m",
        "right(s.metadata_filename, 5) AS f, s.metadata_file_row_number AS n, s.c1 AS a, s.c2 "
        "AS b, s.c3 AS c, s.c4 AS d",
        **{**HEADER, "file_format": {**CSV, "replace_invalid_characters": True}},
        header_search=3,
        fast_parser_min_kb=min_kb,
    )
    p.run()
    assert p.q("select * from @m order by f, n") == [
        ("a.csv", 1, "1", "n", "c", "z"),
        ("b.csv", 1, "2", "n", "c", "z"),
        ("b.csv", 2, "3", "two\nlines", "c", "z"),
        ("c.csv", 1, "4", "n", "c", "z"),
        ("d.csv", 1, "5", "n", "c", "z"),
        ("f.csv", 1, "id", "name", "city", "zip"),
        ("f.csv", 2, "7", "n", "c", "z"),
    ]
    no = "unrecognised header: it has 0 of 4 expected names"
    assert p.ledger("m", "layout, first_error") == {
        "a.csv": ("expected", None),
        "b.csv": ("expected; header in line 2", None),
        "c.csv": ("4 columns; reordered; header in line 3", None),
        "d.csv": ("expected; header in line 2", None),
        "e.csv": (None, no),
        "f.csv": ("expected", None),
        "g.csv": (None, no),
    }
    assert "have their header in line 2" in p.output
    p.file("m/h.csv", "A report\nid,name,city,zip\n8,n,c,z\n", mtime=JAN + 7)
    p.run()
    assert p.q("select a from @m where f = 'h.csv'") == [("8",)] and p.q(
        "select count(*) from @m"
    ) == [(8,)]


@pytest.mark.parametrize("min_kb", [0, 100])
def test_headerless_layout_loads_the_first_line_too(p, min_kb):
    p.file("m/a.csv", "id,name,city,zip\n1,n,c,z\n", mtime=JAN)
    p.file("m/b.csv", "2,n,z\n3,n2,z\n", mtime=JAN + 1)
    p.file("m/c.csv", '\ufeff"4","two\nlines",z\r\n5,n,z\r\n', mtime=JAN + 2)
    p.file("m/d.csv", "6,,z", mtime=JAN + 3)  # a single line
    p.file("m/e.csv", "7,n,c,z\n", mtime=JAN + 4)  # another width
    p.file(
        "m/f.csv", "8,name,z\n", mtime=JAN + 5
    )  # an expected name: could be a header with new names
    p.file(
        "m/g.csv", "key,label,code\n9,n,z\n", mtime=JAN + 6
    )  # no empty field and none with a digit: could be a header
    p.file("m/h.csv.gz", gzip.compress(b"10,n,z\n"), mtime=JAN + 7)  # not read as text
    p.model("m", ABCD, **HEADER, headerless_layout=["id", "name", "zip"], fast_parser_min_kb=min_kb)
    p.run()
    assert p.q("select right(file_name, 5), n, a, b, c, d from @m order by a") == [
        ("a.csv", 1, "1", "n", "c", "z"),
        ("b.csv", 1, "2", "n", None, "z"),
        ("b.csv", 2, "3", "n2", None, "z"),
        ("c.csv", 1, "4", "two\nlines", None, "z"),
        ("c.csv", 2, "5", "n", None, "z"),
        ("d.csv", 1, "6", None, None, "z"),
    ]
    got = p.ledger("m", "layout, first_error")
    for k in "bcd":
        assert got[f"{k}.csv"] == ("3 columns; missing: city; no header", None)
    assert [got[k][1] for k in ("e.csv", "f.csv", "g.csv", "h.csv.gz")] == [
        f"unrecognised header: it has {n} of 4 expected names" for n in (0, 1, 0, 0)
    ]
    # Without the option the first line would be lost without a word, or the file is rejected.
    p.model("m", ABCD, **HEADER, fast_parser_min_kb=min_kb)
    p.run("--full-refresh")
    assert p.q("select a from @m") == [("1",)]


def test_header_search_and_headerless_layout_together(p):
    """Titles, headers and headerless files in one batch, with a two-line skip_header and rows of
    other widths."""
    p.file("m/a.csv", "title\nid,name,city,zip\n1,n,c,z\n", mtime=JAN)
    p.file("m/b.csv", "id,name,city,zip\n2,n,c,z\n", mtime=JAN + 1)
    p.file("m/c.csv", "3,n,c,z\n4,n,z\n5,n\n", mtime=JAN + 2)
    p.model(
        "m",
        ABCD,
        file_format={**CSV, "skip_header": 2},
        header_columns=HEADER["header_columns"],
        header_search=4,
        headerless_layout=HEADER["header_columns"],
        row_layouts=[["id", "name", "zip"]],
    )
    p.run()
    assert p.q("select a, b, c, d, n from @m order by a") == [
        ("1", "n", "c", "z", 1),
        ("2", "n", "c", "z", 1),
        ("3", "n", "c", "z", 1),
        ("4", "n", None, "z", 2),
    ]
    assert p.ledger("m", "rows_rejected, layout") == {
        "a.csv": (0, "expected"),
        "b.csv": (0, "expected; header in line 1"),
        "c.csv": (1, "expected; no header; also rows of 2, 3 fields"),
    }


@pytest.mark.parametrize("min_kb", [0, 100])
def test_a_file_that_mixes_layouts_row_by_row(p, min_kb):
    """Files put together from others: the header is that of one part. A row's width says which
    layout it has."""
    p.file("m/a.csv", "id,name,city,zip\n1,n,c,z\n1,x,n,c,z\nz,1,n\n1,n,c,z\n1,n\n", mtime=JAN)
    p.file(
        "m/b.csv", "id,new,name,city,zip\n2,x,n,c,z\n2,n,c,z\nz,2,n\n2,n,c,z,1,2\n", mtime=JAN + 1
    )
    p.file("m/c.csv", "id,name,city,zip\n3,n,c,z\n", mtime=JAN + 2)
    p.file("m/d.csv", "id,new,name,city,zip\n4,x,n,c,z\n", mtime=JAN + 3)
    p.file(
        "m/e.csv", "zip,name,city,id\nz,n,c,5\n5,x,n,c,z\n", mtime=JAN + 4
    )  # as wide as a layout, other names: the header wins
    p.file("m/f.csv.gz", gzip.compress(b"id,name,city,zip\n6,n,c,z\n"), mtime=JAN + 5)
    p.model("m", ABCD, **HEADER, row_layouts=LAYOUTS, fast_parser_min_kb=min_kb)
    p.run()
    assert p.q(
        "select parse_filename(file_name)[1], n, a, b, c, d from @m order by file_name, n"
    ) == [
        ("a", 1, "1", "n", "c", "z"),
        ("a", 2, "1", "n", "c", "z"),
        ("a", 3, "1", "n", None, "z"),
        ("a", 4, "1", "n", "c", "z"),
        ("b", 1, "2", "n", "c", "z"),
        ("b", 2, "2", "n", "c", "z"),
        ("b", 3, "2", "n", None, "z"),
        ("c", 1, "3", "n", "c", "z"),
        ("d", 1, "4", "n", "c", "z"),
        ("e", 1, "5", "n", "c", "z"),
        ("e", 2, "5", "n", "c", "z"),
    ]
    assert p.ledger("m", "rows_loaded, rows_rejected, first_error, layout, parser") == {
        "a.csv": (
            4,
            1,
            "row 5: the row has 2 fields, the header 4",
            "expected; also rows of 2, 3, 5 fields",
            "exact",
        ),
        "b.csv": (
            3,
            1,
            "row 4: the row has 6 fields, the header 5",
            "5 columns; also rows of 3, 4, 6 fields",
            "exact",
        ),
        "c.csv": (1, 0, None, "expected", "exact" if min_kb else "fast"),
        "d.csv": (1, 0, None, "5 columns", "exact" if min_kb else "fast"),
        "e.csv": (2, 0, None, "4 columns; reordered; also rows of 5 fields", "exact"),
        "f.csv.gz": (
            0,
            0,
            "row_layouts needs the text of the file, which is not read for compressed files "
            "and files over exact_parser_max_mb",
            "expected",
            None,
        ),
    }
    assert "WARNING: header" not in p.output
    p.model("m", ABCD, **HEADER, row_layouts=LAYOUTS, on_load_error="abort")
    p.run("--full-refresh", ok=False)


def test_trailing_blanks_of_rows_with_another_layout(p):
    """The rule for blanks before a CRLF follows the last field of the row, not of the header."""
    p.file(
        "m/a.csv", "id,name,city,zip\r\n1 ,n ,c ,z \r\nz ,1 ,n \r\n1 ,x , n ,c ,z \r\n", mtime=JAN
    )
    p.model(
        "m", ABCD, **{**HEADER, "file_format": {**CSV, "trim_space": True}}, row_layouts=LAYOUTS
    )
    p.run()
    assert p.q("select a, b, c, d from @m order by n") == [
        ("1", "n", "c", "z "),
        ("1", "n ", None, "z"),
        ("1", "n", "c", "z "),
    ]


def test_random_rows_of_several_layouts(p):
    """Independent oracle for row_layouts: any header, rows of any known layout."""
    rng = random.Random(5)
    names = [f"c{i}" for i in range(6)]
    layouts = [names, ["x", *names], names[:2] + names[3:], [*reversed(names), "x", "y"]]
    words = ["", "a", "two words", 'say "hi"', "a,b", "line\nbreak", "é"]
    want = []
    for i in range(40):
        rows, header = [], rng.choice(layouts)
        for n in range(1, rng.choice([2, 30, 900])):
            layout = header if i % 4 == 0 else rng.choice(layouts)
            rows.append([rng.choice(words) for _ in layout])
            got = dict(zip(layout, rows[-1]))
            want.append((f"f{i:02}.csv", n, *[got.get(k) or None for k in names]))
        buf = io.StringIO()
        csv.writer(buf, quoting=rng.choice([csv.QUOTE_ALL, csv.QUOTE_MINIMAL])).writerows(
            [header] + rows
        )
        p.file(f"m/f{i:02}.csv", buf.getvalue(), mtime=JAN + i)
    p.model(
        "m",
        "right(s.metadata_filename, 7) AS f, s.metadata_file_row_number AS n, "
        + ", ".join(f"s.c{i + 1} AS v{i}" for i in range(6)),
        file_format=CSV,
        header_columns=names,
        row_layouts=layouts,
        batch_max_files=15,
    )
    p.run()
    assert len(want) > 5000 and p.q("select * from @m order by f, n") == want
    assert {r[0] for r in p.q("select distinct parser from @file_ingest_ledger")} == {
        "exact",
        "fast",
    }


@pytest.mark.parametrize("fmt", [{}, {"trim_space": True}])
def test_random_layouts_match_pythons_csv_reader(p, fmt):
    """Independent oracle: every parser, several batches, random column sets and orders, rows of
    any width."""
    rng = random.Random(11)
    names = [f"col {i}" for i in range(8)]
    words = ["", "x", "two words", 'say "hi"', "a,b", "line\nbreak", "é", "-1.50"]
    want, layouts = [], set()
    for i in range(80):
        header = list(names)
        if rng.random() < 0.7:
            for gone in rng.sample(names, k=rng.choice([0, 1, 2])):
                header.remove(gone)
            if len(header) == 8:  # with a missing column, an unknown one could be a rename
                for k in range(rng.choice([0, 1, 3])):
                    header.insert(rng.randrange(len(header) + 1), f"new {k}")
            if rng.random() < 0.4:
                rng.shuffle(header)
        layouts.add(tuple(header))
        rows = [
            [
                rng.choice(words)
                for _ in range(max(1, len(header) + (rng.choice([0, 0, 0, -1, 2]) if i % 3 else 0)))
            ]
            for _ in range(rng.choice([0, 1, 40, 700]))
        ]
        buf = io.StringIO()
        csv.writer(
            buf,
            quoting=rng.choice([csv.QUOTE_ALL, csv.QUOTE_MINIMAL]),
            lineterminator=rng.choice(["\n", "\r\n"]),
        ).writerows([header] + rows)
        p.file(f"m/f{i:02}.csv", buf.getvalue(), mtime=JAN + i)
        for n, row in enumerate(
            list(csv.reader(io.StringIO(buf.getvalue(), newline="")))[1:], start=1
        ):
            got = dict(zip(header, row))
            want.append((f"f{i:02}.csv", n, *[got.get(k) or None for k in names]))
    p.model(
        "m",
        "right(s.metadata_filename, 7) AS f, s.metadata_file_row_number AS n, "
        + ", ".join(f"s.c{i + 1} AS v{i}" for i in range(8)),
        file_format={**CSV, **fmt},
        header_columns=names,
        batch_max_files=33,
        fast_parser_min_kb=2,
    )
    p.run()
    assert len(want) > 9000 and len(layouts) > 30
    assert p.q("select * from @m order by f, n") == want
    assert {r[0] for r in p.q("select distinct parser from @file_ingest_ledger")} == {
        "exact",
        "fast",
    }


# ------------------------------------------------- which SELECT lists are accepted


REFUSED = [
    "TRY_CAST(COLUMNS('c[0-9]+') AS VARCHAR) AS x",
    "COLUMNS('c.')",
    "upper(COLUMNS(['a', 'b']))",
    "coalesce(*COLUMNS('c.')) AS x",
    "*",
    "s.*",
    "* EXCLUDE (a)",
    "unnest([s.a, s.b]) AS x",
    "unnest({'x': s.a, 'y': s.b})",
    "s AS x",
    "count(*) AS x",
    "max(s.a) AS x",
    "row_number() OVER () AS x",
    "lag(s.a) OVER (ORDER BY s.b) AS x",
    "#1 AS x",
    "[s.a, COLUMNS('c.')] AS x",
    "CASE WHEN true THEN COLUMNS('c.') END AS x",
]
ACCEPTED = {
    "CASE WHEN s.a = '1' THEN s.b ELSE s.c END AS x": "2",
    "coalesce(nullif(s.a, '1'), s.b) AS x": "2",
    "list_transform([s.a, s.b], lambda q: q || s.c)[2] AS x": "23",
    "s.a::INTEGER + 1 AS x": 2,
    "s.a || '-' || upper(trim(s.b)) AS x": "1-2",
    "s.a BETWEEN '0' AND '5' AND s.b IN ('2', '4') AS x": True,
    "s.b[1:1] AS x": "2",
    "struct_pack(p := s.a).p AS x": "1",
    "extract(year FROM strptime('2026-' || s.b, '%Y-%m')) AS x": 2026,
    "s.a IS NOT NULL AS x": True,
    "NULL::VARCHAR AS x": None,
}


@pytest.mark.parametrize("by_position", [True, False])
def test_only_items_that_make_one_value_of_one_row_are_accepted(p, by_position):
    p.file("m/a.csv", "a,b,c\n1,2,3\n")
    names = {"a": "c1", "b": "c2", "c": "c3"}
    config = {"file_format": CSV, **({"match_columns": "position"} if by_position else {})}

    def item(sql: str) -> str:
        return re.sub(r"\bs\.([abc])\b", lambda m: f"s.{names[m[1]]}", sql) if by_position else sql

    for sql in REFUSED:
        p.model("m", f"{item(sql)}, {item('s.c')} AS z", **config)
        assert "file_ingest: " in p.run(ok=False), sql
        assert p.q(
            "select count(*) from information_schema.tables where table_name = 'm' "
            f"and table_schema = '{p.schema}'"
        ) == [(0,)], sql
    for sql, value in ACCEPTED.items():
        p.model("m", f"{item(sql)}, {item('s.c')} AS z", **config)
        p.run("--full-refresh")
        assert p.q("select x, z from @m") == [(value, "3")], sql


@pytest.mark.parametrize(
    "select",
    [
        "s.metadata_filename AS name, upper(name) AS x",
        "'const' AS name, name AS x",
        's.c1 AS "NAME", CASE WHEN true THEN name END AS x',
        "s.c1 AS name, (SELECT name) AS x",
    ],
)
def test_an_alias_is_checked_also_if_no_column_is_read_by_name(p, select):
    p.file("m/a.csv", "id,name\n1,Alice\n")
    p.model("m", select, file_format=CSV)
    assert "is an alias in the SELECT and could also be a column" in p.run(ok=False)
    if "SELECT" not in select:  # with match_columns = 'position' the file has no names
        p.model("m", select, file_format=CSV, match_columns="position")
        p.run()

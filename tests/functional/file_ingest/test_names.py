"""file_ingest: columns that the model reads by their header name, and the choice that a file with
a header asks for: by name, or by position on request."""

import csv
import gzip
import io
import random

import pytest

from tests.functional.file_ingest.support import ALL3, BY_POSITION, CSV, JAN, PARSERS, abc

#: The model of most tests: three of the files' columns, in another order than they have there.
NAMED = (
    "s.metadata_filename AS file_name, s.metadata_file_row_number AS n, "
    'CAST(s."Order ID" AS BIGINT) AS a, s.city AS b, s."Zip Code" AS c'
)


@pytest.mark.parametrize("parser", PARSERS)
def test_names_find_their_columns_in_every_layout(p, parser):
    p.file("m/a.csv", "Order ID,Name,City,Zip Code\n1,n1,c1,z1\n", mtime=JAN)
    p.file("m/b.csv", '\ufeff"zip code", CITY ,order id\r\nz2,c2,2\r\n', mtime=JAN + 1)
    p.file("m/c.csv", "x,y,Order ID,q,Zip Code,r,City\n.,.,3,.,z3,.,c3\n.,.,4\n", mtime=JAN + 2)
    p.file("m/d.csv.gz", gzip.compress(data=b"City,Zip Code,Order ID\nc5,z5,5\n"), mtime=JAN + 3)
    p.model("m", NAMED, file_format=CSV, **PARSERS[parser])
    p.run()
    assert p.q("select a, b, c from @m order by a") == [
        (1, "c1", "z1"),
        (2, "c2", "z2"),
        (3, "c3", "z3"),
        (4, None, None),
        (5, "c5", "z5"),
    ]
    layouts = {name: row[0] for name, row in p.ledger("m", "layout").items()}
    assert layouts.pop("c.csv").startswith("7 columns")
    assert layouts == {"a.csv": "4 columns", "b.csv": "3 columns", "d.csv.gz": "3 columns"}
    assert p.ledger("m", "parser")["a.csv"] == (parser,)
    # A column that the model doesn't read is no news.
    assert "Extra columns" not in p.output and "header of" not in p.output
    p.run()
    assert p.q("select count(*) from @m") == [(5,)]


def test_a_missing_name_rejects_the_file_until_the_model_explains_it(p):
    p.file("m/good.csv", "Order ID,City,Zip Code,Note\n1,c1,z1,x\n", mtime=JAN)
    p.file("m/renamed.csv", "Order ID,City,Postcode,Note\n2,c2,z2,x\n", mtime=JAN + 1)
    p.file("m/twice.csv", "Order ID,City,City,Zip Code\n3,c3,d3,z3\n", mtime=JAN + 2)
    p.file("m/other.csv", "key,label,sum\n4,x,1\n", mtime=JAN + 3)
    p.file("m/bare.csv", "City,Order ID\nc5,5\n", mtime=JAN + 4)
    p.model("m", NAMED, file_format=CSV)
    p.run()
    # In bare.csv no other column could be the missing one.
    assert abc(p, order="a") == [(1, 1, "c1", "z1"), (1, 5, "c5", None)]
    assert p.ledger("m", "layout")["bare.csv"] == ("2 columns; missing: zip code",)
    assert "2 columns; missing: zip code. Missing columns are NULL" in p.output
    assert dict(p.rejects()) == {
        "renamed.csv": "header lacks 'zip code'. If it was renamed, add the new name to "
        "header_aliases; "
        "it could be 'postcode', 'note'. If these files never had it, list the header in "
        "header_columns, and it is read as NULL",
        "twice.csv": "header has 'city' 2 times instead of 1",
        "other.csv": "unrecognised header: it has 0 of 3 expected names",
    }
    # First way out: it is the same column.
    p.model("m", NAMED, file_format=CSV, header_aliases={"Zip Code": "Postcode"})
    p.run()
    assert (1, 2, "c2", "z2") in abc(p)
    assert p.ledger("m", "layout")["renamed.csv"] == ("4 columns; renamed: zip code as postcode",)
    # The other: the model says what the other columns are, one by one or as a whole header.
    p.model("m", NAMED, file_format=CSV, header_ignore=["Postcode", "note"])
    p.run("--full-refresh")
    assert (1, 2, "c2", None) in abc(p)
    header = ["Order ID", "City", "Zip Code", "Note", "Postcode"]
    p.model("m", NAMED, file_format=CSV, header_columns=header)
    p.run("--full-refresh")
    assert (1, 2, "c2", None) in abc(p)


def test_a_long_list_of_candidates_is_cut(p):
    names = ",".join(f"x{i}" for i in range(20))
    p.file("m/a.csv", f"Order ID,City,{names}\n1,c\n", mtime=JAN)
    p.model("m", NAMED, file_format=CSV)
    p.run()
    assert (
        "it could be 'x0', 'x1', 'x2', 'x3', 'x4', 'x5', 'x6', 'x7' or one of 12 more."
        in (p.rejects()[0][1])
    )


def test_a_missing_name_stops_the_model_with_abort(p):
    p.file("m/a.csv", "Order ID,City,Zip Code\n1,c,z\n", mtime=JAN)
    p.file("m/b.csv", "Order ID,City,Postcode\n2,c,z\n", mtime=JAN + 1)
    p.model("m", NAMED, file_format=CSV, on_load_error="abort")
    p.run(ok=False)
    assert "m/b.csv: header lacks 'zip code'" in p.output
    assert p.q("select count(*) from duckdb_tables() where table_name = 'm'" + in_schema(p)) == [
        (0,)
    ]


def in_schema(p) -> str:
    return f" and schema_name = '{p.schema}'"


def test_names_and_numbers_with_header_columns(p):
    """The list gives the numbers their meaning, so both forms can be used in one model."""
    p.file("m/a.csv", "id,name,zip\n1,n1,z1\n", mtime=JAN)
    p.file("m/b.csv", "postal_code,new,id,name\nz2,x,2,n2\n", mtime=JAN + 1)
    p.model(
        "m",
        "s.metadata_file_row_number AS n, s.ID AS a, s.c2 AS b, s.Postal_Code AS c",
        file_format=CSV,
        header_columns=["id", "name", ["zip", "postal_code"]],
    )
    p.run()
    assert abc(p, order="a") == [(1, "1", "n1", "z1"), (1, "2", "n2", "z2")]
    assert p.ledger("m", "layout") == {
        "a.csv": ("expected",),
        "b.csv": ("4 columns; extra: new; renamed: zip as postal_code; reordered",),
    }


def test_names_in_expressions(p):
    """Every place in a SELECT where a file's column can stand, and names that need quotes."""
    header = ["user", 'it\'s 100% "odd", yes', "a.b", "größe", "select", "Day", "tags", "s", "note"]
    row = ["u1", "odd", "dot", "XL", "kw", "1/5/2024", "x|y", "own", ""]
    buffer = io.StringIO()
    csv.writer(buffer).writerows([header, row])
    p.file("m/a.csv", buffer.getvalue(), mtime=JAN)
    p.model(
        "m",
        's."user" AS u, s."it\'s 100% ""odd"", yes" AS odd, "a.b", s."Größe" AS size, '
        's."select" AS kw, CAST(s.day AS DATE) AS d, TRY_CAST(day AS TIMESTAMP) AS ts, '
        "list_transform(string_split(tags, '|'), lambda t: t || upper(s.tags)) AS l, "
        "current_date IS NOT NULL AS today, coalesce(s.missing_not, 'x') IS NULL AS gone, "
        's."s" AS own, "Größe" || s."select" AS joined, '
        "current_user AS login, "
        "CAST(s.day AS VARCHAR(8)) AS short",
        file_format=CSV,
        header_aliases={"missing_not": ["tags2"]},
    )
    # note could be missing_not under a new name.
    p.run()
    assert p.rejects()[0][1].startswith("header lacks 'missing_not'")
    p.file("m/a.csv", buffer.getvalue().replace("s,note", "s,tags2", 1), mtime=JAN + 1)
    p.run()
    columns = 'u, odd, "a.b", size, kw, d::varchar, ts::varchar, l, today, gone, own, joined'
    assert p.q(f"select {columns}, login = current_user, short from @m") == [
        ("u1", "odd", "dot", "XL", "kw", "2024-01-05", "2024-01-05 00:00:00", ["xX|Y", "yX|Y"])
        + (True, False, "own", "XLkw", True, "1/5/2024")
    ]


def test_a_subquery_keeps_its_own_columns(p):
    """Inside it, only a name with the stage's alias is a column of the file. (skip_row can't have
    subqueries: DuckDB's TRY refuses them.)"""
    p.file("m/a.csv", "City,v\nabc,7\n", mtime=JAN)
    p.model(
        "m",
        "(SELECT max(v) || s.City FROM (VALUES (1), (2)) AS x(v)) AS a",
        file_format=CSV,
        on_load_error="abort",
    )
    p.run()
    assert p.q("select a from @m") == [("2abc",)]


def test_a_value_longer_than_its_type_rejects_the_row(p):
    p.file("m/a.csv", "City,Order ID,Zip Code\nabc,1,z\nabcd,2,z\nabc,x,z\n", mtime=JAN)
    p.model("m", 'CAST(s.City AS VARCHAR(3)) AS a, CAST("Order ID" AS INT) AS b', file_format=CSV)
    p.run()
    assert p.q("select a, b from @m") == [("abc", 1)]
    assert p.ledger("m") == {"a.csv": (1, 2, "row 2: column a")}


def test_names_with_the_header_options(p):
    """header_search, headerless_layout and row_layouts work with names in the SELECT alone."""
    p.file("m/a.csv", "City,Note,Order ID,Zip Code\nc1,x,1,z1\nz2,2,c2\n", mtime=JAN)
    p.file("m/b.csv", "A report\n\nOrder ID,City,Zip Code\n3,c3,z3\n", mtime=JAN + 1)
    p.file("m/c.csv", "4,c4,z4,x,\n5,c5,z5,x,y\n", mtime=JAN + 2)
    p.file("m/d.csv", "Order No,Town,Note,,\n6,c6,z6,x,y\n", mtime=JAN + 3)
    p.model(
        "m",
        NAMED,
        file_format=CSV,
        header_search=5,
        headerless_layout=["order id", "city", "zip code", "note", "flag"],
        row_layouts=[["Zip Code", "Order ID", "City"]],
    )
    p.run()
    assert abc(p, order="a") == [
        (1, 1, "c1", "z1"),
        (2, 2, "c2", "z2"),
        (1, 3, "c3", "z3"),
        (1, 4, "c4", "z4"),
        (2, 5, "c5", "z5"),
    ]
    assert p.ledger("m", "layout, first_error") == {
        "a.csv": ("4 columns; also rows of 3 fields", None),
        "b.csv": ("3 columns; header in line 3", None),
        "c.csv": ("5 columns; no header", None),
        # Its first line has an empty field and the right width, but also a name of the layout.
        "d.csv": (None, "unrecognised header: it has 0 of 3 expected names"),
    }


def test_random_files_by_name_match_pythons_csv_reader(p):
    """Independent oracle: any column order, extra columns, every parser, several batches."""
    rng = random.Random(7)
    names = [f"Col {i}" for i in range(5)]
    words = ["", "x", "two words", 'say "hi"', "a,b", "line\nbreak", "é", "-1.50"]
    want, headers = [], set()
    for i in range(60):
        header = names + [f"new {k}" for k in range(rng.choice([0, 1, 4]))]
        rng.shuffle(header)
        headers.add(tuple(header))
        rows = [[rng.choice(words) for _ in header] for _ in range(rng.choice([0, 1, 40, 500]))]
        buffer = io.StringIO()
        csv.writer(
            buffer,
            quoting=rng.choice([csv.QUOTE_ALL, csv.QUOTE_MINIMAL]),
            lineterminator=rng.choice(["\n", "\r\n"]),
        ).writerows([[h.upper() for h in header]] + rows)
        p.file(f"m/f{i:02}.csv", buffer.getvalue(), mtime=JAN + i)
        for n, row in enumerate(rows, start=1):
            got = dict(zip(header, row))
            want.append((f"f{i:02}.csv", n, *[got[name] or None for name in reversed(names)]))
    p.model(
        "m",
        "right(s.metadata_filename, 7) AS f, s.metadata_file_row_number AS n, "
        + ", ".join(f's."{name}" AS v{i}' for i, name in enumerate(reversed(names))),
        file_format=CSV,
        batch_max_files=25,
        fast_parser_min_kb=2,
    )
    p.run()
    assert len(want) > 5000 and len(headers) > 40
    assert p.q("select * from @m order by f, n") == want
    assert set(p.q("select distinct parser from @file_ingest_ledger")) == {("exact",), ("fast",)}


# ------------------------------------------------- by position only on request


def test_a_header_and_numbers_need_a_choice(p):
    """The error comes before anything is created, and each way out that it names works."""
    p.file("m/a.csv", "id,name,city\n1,x,y\n", mtime=JAN)
    p.file("m/b.csv", "id,new,name,city\n2,NEW,x,y\n", mtime=JAN + 1)
    p.model("m", ALL3, file_format=CSV)
    p.run(ok=False)
    assert "the files have a header (skip_header is 1), but the model reads c1, c2, c3" in p.output
    for way_out in ('s."Header Name" in place of s.c1', "header_columns", "match_columns = 'pos"):
        assert way_out in p.output
    tables = f"select count(*) from duckdb_tables() where table_name = 'm'{in_schema(p)}"
    assert p.q(tables) == [(0,)]

    by_name = "s.metadata_filename AS file_name, s.metadata_file_row_number AS n, "
    p.model("m", by_name + "s.id AS a, s.name AS b, s.city AS c", file_format=CSV)
    p.run()
    assert abc(p) == [(1, "1", "x", "y"), (1, "2", "x", "y")]
    p.model("m", ALL3, file_format=CSV, header_columns=["id", "name", "city"])
    p.run("--full-refresh")
    assert abc(p) == [(1, "1", "x", "y"), (1, "2", "x", "y")]
    p.model("m", ALL3, **BY_POSITION)
    p.run("--full-refresh")
    assert abc(p) == [(1, "1", "x", "y"), (1, "2", "NEW", "x")]
    assert set(p.ledger("m", "layout").values()) == {(None,)}


@pytest.mark.parametrize("file_format", [{"type": "csv"}, {}])
def test_a_model_has_to_say_whether_the_files_have_a_header(p, file_format):
    """Else a forgotten skip_header would be a silent choice for reading by position."""
    p.file("m/a.csv", "id,name\n1,x\n", mtime=JAN)
    p.model("m", "s.c1 AS a, s.c2 AS b", file_format=file_format)
    p.run(ok=False)
    for way_out in ("set skip_header to 0", 's."Header Name"', "match_columns = 'position'"):
        assert way_out in p.output
    for said in ({"file_format": {**file_format, "skip_header": 0}}, {"match_columns": "position"}):
        p.model("m", "s.c1 AS a, s.c2 AS b", **{"file_format": file_format, **said})
        p.run("--full-refresh")
        assert p.q("select a, b from @m order by a") == [("1", "x"), ("id", "name")]
    # Nothing to choose without a column.
    p.model("m", "s.metadata_file_row_number AS n", file_format=file_format)
    p.run("--full-refresh")
    assert p.q("select count(*) from @m") == [(2,)]


def test_files_without_a_header_need_no_choice(p):
    p.file("m/a.csv", "1,x,y\n2,x,y\n", mtime=JAN)
    p.file("only_metadata/a.csv", "h\n1\n", mtime=JAN)
    p.model("m", ALL3, file_format={**CSV, "skip_header": 0})
    p.model("only_metadata", "s.metadata_file_row_number AS n", file_format=CSV)
    p.run()
    assert abc(p) == [(1, "1", "x", "y"), (2, "2", "x", "y")]
    assert p.q("select n from @only_metadata") == [(1,)]


NO_HEADER = {**CSV, "skip_header": 0}
ID = "s.id AS a"


@pytest.mark.parametrize(
    "select, config, message",
    [
        (ID, {"file_format": NO_HEADER}, "skip_header is 0, so the files have no header"),
        ("s.c1 AS a", {"file_format": NO_HEADER, "match_columns": "name"}, "skip_header is 0"),
        (ID, {"file_format": {"type": "json"}}, "a JSON document has one column, c1"),
        (ID, {"match_columns": "guess"}, "match_columns must be name or position, not guess"),
        (ID, {"match_columns": "position"}, 'contradicts the names in the SELECT, "id"'),
        (
            "s.c1 AS a",
            {"match_columns": "position", "header_columns": ["id"]},
            "contradicts header_columns",
        ),
        ("s.c1 AS a", {"match_columns": "name"}, "reads c1 by position"),
        (ID + ", s.c2 AS b", {}, 'the model reads "id" by name and c2 by position'),
        (
            ID,
            {"on_header_mismatch": "position"},
            "on_header_mismatch = 'position' needs header_col",
        ),
        (ID, {"header_columns": ["key"]}, 'the model reads "id", which is not in header_columns'),
        (ID, {"header_columns": ["id", "id"]}, "header_columns has that name 2 times"),
        (
            ID,
            {"header_columns": ["id"], "header_aliases": {"id": ["key"]}},
            "with header_columns, write aliases in it",
        ),
        (ID, {"header_aliases": {"key": ["id"]}}, "header_aliases has 'key', which the model does"),
        (ID, {"header_aliases": ["id"]}, "header_aliases maps a name in the SELECT"),
        (
            ID + ", s.zip AS b",
            {"header_aliases": {"id": ["zip"]}},
            "header_aliases uses the name 'zip' for two different columns",
        ),
        (ID, {"header_aliases": {"id": [""]}}, "header_aliases has an empty name"),
        (ID, {"header_ignore": ["ID"]}, "'ID' is in header_ignore, but the model reads it"),
        (ID + ', "user" AS b', {}, 'Write s."user" for the column of the file, or current_user'),
        (
            "CAST(s.amount AS INT) AS amount, amount * 2 AS b",
            {},
            '"amount" is an alias in the SELECT and could also be a column of the file',
        ),
        ("s.c1 AS a", {"header_aliases": {"id": ["key"]}}, "need the names of the columns"),
    ],
)
def test_contradictions_are_refused(p, select, config, message):
    p.model("m", select, **{"file_format": CSV, **config})
    p.run(ok=False)
    assert message in p.output


def test_a_column_wins_over_an_alias_of_the_same_name(p):
    """As in SQL, where header_columns says which columns there are. An alias that is no column
    is the alias."""
    p.file("m/a.csv", "name,code,n\nAlice,A1,5\n", mtime=JAN)
    p.model(
        "m",
        "name AS code, code AS name, CAST(n AS INT) AS twice, twice * 2 AS four, 'x' AS n, n AS m",
        file_format=CSV,
        header_columns=["name", "code", "n"],
    )
    p.run()
    p.q("create table @t as select 'Alice' as name, 'A1' as code, '5' as n")
    plain = p.q(
        "select name AS code, code AS name, CAST(n AS INT) AS twice, twice * 2 AS four, 'x' AS n, "
        "n AS m from @t"
    )
    assert p.q("select * from @m") == plain == [("Alice", "A1", 5, 10, "x", "5")]


@pytest.mark.parametrize(
    "select",
    [
        "name AS code, code AS name",
        "s.name AS code, upper(code) AS other",
        "CAST(s.name AS INT) AS n, n + 1 AS other",
    ],
)
def test_an_alias_that_could_be_a_column_is_refused(p, select):
    """Without header_columns nobody knows whether the files have a column of that name."""
    p.file("m/a.csv", "name,code\nAlice,A1\n", mtime=JAN)
    p.model("m", select, file_format=CSV)
    message = "is an alias in the SELECT and could also be a column of the file"
    assert message in p.run(ok=False)


def test_an_alias_like_its_own_column_is_no_contradiction(p):
    p.file("m/a.csv", "amount,user\n5,u\n", mtime=JAN)
    p.model(
        "m",
        "s.amount AS amount, amount || 'x' AS b, CAST(s.amount AS INT) AS n",
        file_format=CSV,
    )
    p.run()
    assert p.q("select amount, b, n from @m") == [("5", "5x", 5)]


def test_names_with_empty_and_a_schema_change(p):
    p.file("m/a.csv", "Order ID,City\n1,c1\n", mtime=JAN)
    p.model("m", 'CAST(s."Order ID" AS BIGINT) AS id', file_format=CSV)
    p.run("--empty")
    assert p.q("select count(*) from @m") == [(0,)] and p.ledger("m") == {}
    p.run()
    p.file("m/b.csv", "City,Order ID\nc2,2\n", mtime=JAN + 1)
    p.model("m", 'CAST(s."Order ID" AS BIGINT) AS id, s.City', file_format=CSV)
    p.run()
    assert p.q("select id, city from @m order by id") == [(1, None), (2, "c2")]
    assert [row[0] for row in p.q("describe @m")] == ["id", "City"]

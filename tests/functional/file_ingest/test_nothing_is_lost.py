"""file_ingest: a file is never recorded as loaded when rows of it are missing, whatever it is
called and however broken it is. It is loaded, or left out with a reason, or the model fails."""

import csv
import gzip
import io
import random

import pytest

from tests.functional.file_ingest.support import BY_POSITION, CSV, JAN, PARSERS

NAMED = "s.metadata_filename AS file_name, CAST(s.id AS BIGINT) AS id, s.name AS name, s.city AS b"
#: As patterns, the first three match data1.csv too, and [1] doesn't match itself.
PATTERNS = ["data[1].csv", "data?.csv", "d*.csv", "[*]?].csv", "{x}.csv"]
OPEN = "{% macro _fi_open(url) -%}{{ return("


def rows(*lines: str, header: str = "id,name,city") -> str:
    return "\n".join([header, *lines, ""])


def thousand(second: str) -> str:
    """1000 rows, of which the second is the given one."""
    lines = [f"{i},n{i},c{i}" for i in range(1, 1001)]
    lines[1] = second
    return rows(*lines)


# ------------------------------------------------- names


@pytest.mark.parametrize("parser", PARSERS)
def test_names_that_look_like_patterns(p, parser):
    p.file("m/data1.csv", rows("1,x,y", "2,x,y"), mtime=JAN)
    for i, name in enumerate(PATTERNS):
        p.file(f"m/{name}", rows(f"{10 + i},x,y"), mtime=JAN + i)
    p.model("m", NAMED, file_format=CSV, **PARSERS[parser])
    p.run()
    assert p.q("select id from @m order by id") == [(1,), (2,), (10,), (11,), (12,), (13,), (14,)]
    loaded = {name: (1, parser) for name in PATTERNS} | {"data1.csv": (2, parser)}
    assert p.ledger("m", "rows_loaded, parser") == loaded
    p.run()
    assert p.q("select count(*) from @m") == [(7,)]


@pytest.mark.parametrize("parser", [*PARSERS, "json"])
def test_a_file_that_no_parser_read_is_not_loaded(p, parser):
    """Whatever the reason: here the reader is asked for another name."""
    if parser == "json":
        p.file("m/data[1].json.gz", gzip.compress(data=b'{"a": 1}\n'))
        p.model("m", "s.c1 ->> '$.a' AS a", file_format={"type": "json"})
    else:
        p.file("m/data[1].csv", rows("10,x,y"))
        p.model("m", NAMED, file_format=CSV, **PARSERS[parser])
    p.change_macro(OPEN, OPEN + "url ~ \" || 'x'\") if true else (")
    try:
        p.run()
    except AssertionError:  # DuckDB's readers fail; read_blob says nothing
        assert "No files found that match" in p.output
    ledger = p.q("select event, first_error from @file_ingest_ledger")
    assert ledger in (
        [],
        [("reject", "the file was listed, but the server did not find it when it was read")],
    )
    p.restore_macro()
    p.run()
    assert p.q("select count(*) from @m") == [(1,)]


def test_files_without_rows_are_loaded(p):
    """The other side: a file that was read and has no row is done with."""
    header = "id,name,city"
    contents = [header, header + "\n", header + "\r\n\r\n", header + "\r"]
    for i, text in enumerate(contents):
        p.file(f"m/{i}.csv", text)
        p.file(f"m/{i}z.csv.gz", gzip.compress(data=text.encode()))
    p.file("j/a.json", " \n")
    p.file("j/b.json.gz", gzip.compress(data=b" \n"))
    for name, parser in PARSERS.items():
        p.model(f"m_{name}", NAMED, folder="m", file_format=CSV, **PARSERS[name])
    p.model("j", "s.c1 ->> '$.a' AS a", file_format={"type": "json"})
    p.run()
    for name in PARSERS:
        assert p.rejects(f"m_{name}") == []
        loaded = p.ledger(f"m_{name}", "event, rows_loaded")
        assert len(loaded) == 8 and set(loaded.values()) == {("load", 0)}
    assert set(p.ledger("j", "event, rows_loaded").values()) == {("load", 0)}


# ------------------------------------------------- quotes that are never closed

UNCLOSED = {
    "second row": (thousand('2,"n2,c2'), "998 more line(s) would be lost"),
    "last field": (thousand('2,n2,"c2'), "998 more line(s) would be lost"),
    "last row": (rows("1,a,b", '2,"n2,c2'), "a quote in the last record is never closed"),
    "last row, after another quote": (
        rows("1,a,b", '2,5",z', '3,6","c2'),
        "a quote in the last record is never closed",
    ),
    "last row, after a line end": (
        rows("1,a,b", '2,"x\ny","c2'),
        "a quote in the last record is never closed",
    ),
    "over two lines": (rows("1,a,b", '2,"n2\nc2'), "1 more line(s) would be lost"),
    "every row": (rows('1,"a,b', "2,a,b"), "1 more line(s) would be lost"),
    "after line ends in quotes": (
        rows('1,"a\n\nb\r\nc",d', '2,"n2,c2', "3,x,y"),
        "1 more line(s) would be lost",
    ),
}


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
@pytest.mark.parametrize("compressed", [True, False])
@pytest.mark.parametrize("case", UNCLOSED)
def test_an_unclosed_quote_never_passes_as_a_clean_load(p, case, compressed, on_load_error):
    text, reason = UNCLOSED[case]
    name = "m/a.csv.gz" if compressed else "m/a.csv"
    p.file(name, gzip.compress(data=text.encode()) if compressed else text)
    config = {**CSV, "quote": '"'}
    p.model(
        "m",
        NAMED,
        file_format=config,
        on_load_error=on_load_error,
        exact_parser_max_mb=1500 if compressed else 0,
    )
    if on_load_error == "abort":
        assert reason in p.run(ok=False)
        return
    p.file("m/good.csv", rows("7,x,y"))
    p.run()
    assert p.q("select id from @m") == [(7,)]
    ((file, found),) = p.rejects()
    assert file == name[2:] and reason in found
    assert reason in p.output


@pytest.mark.parametrize("by_position", [True, False])
def test_an_unclosed_quote_in_files_of_several_layouts(p, by_position):
    p.file("m/a.csv.gz", gzip.compress(data=rows('1,"a,b', "2,a,b").encode()), mtime=JAN)
    p.file(
        "m/b.csv.gz", gzip.compress(data=rows('a,"3,b', "b,4,b", header="name,id,city").encode())
    )
    p.file("m/c.csv.gz", gzip.compress(data=rows("a,5,b", header="name,id,city").encode()))
    if by_position:
        p.model("m", "s.c1 AS a", **BY_POSITION)
    else:
        p.model("m", NAMED, file_format=CSV)
    p.run()
    assert p.q("select count(*) from @m") == [(1,)]
    assert [name for name, _ in p.rejects()] == ["a.csv.gz", "b.csv.gz"]


def test_a_bad_row_that_the_reader_reports_costs_only_itself(p):
    p.file("m/a.csv.gz", gzip.compress(data=thousand('2,"n"2,c2').encode()))
    p.file("m/b.csv.gz", gzip.compress(data=rows("1,a,b", '2,"n"2,c2').encode()))
    p.file("m/c.csv.gz", gzip.compress(data=rows('1,5",b', '2,"a\n\n\nb",c', '3,6",7"').encode()))
    p.model("m", NAMED, file_format=CSV)
    p.run()
    assert p.ledger("m") == {
        "a.csv.gz": (999, 1, "line 3: UNQUOTED VALUE"),
        "b.csv.gz": (1, 1, "line 3: UNQUOTED VALUE"),
        "c.csv.gz": (3, 0, None),
    }


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
def test_broken_bytes_and_line_ends_in_quotes_are_no_loss(p, on_load_error):
    """In a column that the model doesn't read, a byte that is not UTF-8 costs nothing; in another
    one it costs its row, over however many lines that goes."""
    unread = b'id,name,city,x\n1,a,"b\n\nc","\xff\nq\xff"\n2,"a\nb",c,\xff\n3,a,b,"\xff"\n'
    p.file("m/a.csv.gz", gzip.compress(data=unread))
    read = b'4,"a\xff\n\nb",c,\n5,"\xff",c,\n6,"a\nb",c,\n7,"a\n\xff\nb","c\nd",\n8,"n"n,c,\n'
    if on_load_error == "skip_row":
        p.file("m/b.csv.gz", gzip.compress(data=b"id,name,city,x\n" + read))
        p.file("m/c.csv.gz", gzip.compress(data=b"id,name,city,x\n" + read + b'9,"a,b,\n'))
        p.file("m/d.csv.gz", gzip.compress(data=b'id,name,city,x\n1,a,"b,\xff\n'))
        p.file("m/e.csv.gz", gzip.compress(data=b'id,name,city,x\n1,a,"b\n",\n2,\xff,"l\nb"\n'))
    p.model("m", NAMED, file_format=CSV, on_load_error=on_load_error)
    p.run()
    assert p.ledger("m").pop("a.csv.gz") == (3, 0, None)
    if on_load_error == "skip_row":
        assert p.q("select list(id order by id) from @m") == [([1, 1, 2, 3, 6],)]
        assert p.ledger("m", "rows_loaded, rows_rejected")["b.csv.gz"] == (1, 4)
        assert p.ledger("m", "rows_loaded, rows_rejected")["e.csv.gz"] == (1, 1)
        assert [name for name, _ in p.rejects()] == ["c.csv.gz", "d.csv.gz"]
        assert all("never closed" in reason for _, reason in p.rejects())


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
@pytest.mark.parametrize(
    "body",
    [
        # the last line looks whole by itself, but is the end of a value that is never closed
        b'1,"\n""",x,\n2,"\n\n","""""\n',
        # lines with a broken byte must not make up for the lines that are lost
        b"".join(b"%d,a,b,\xff\n" % n for n in range(9)) + b'9,"a,b,\n10,a,b,\n11,a,b,\n',
    ],
    ids=["last line looks whole", "broken bytes"],
)
def test_an_unclosed_quote_that_is_hard_to_see(p, body, on_load_error):
    p.file("m/a.csv.gz", gzip.compress(data=b"id,name,city,x\n" + body))
    p.model("m", NAMED, file_format=CSV, on_load_error=on_load_error)
    p.run(ok=on_load_error == "skip_row")
    if on_load_error == "skip_row":
        assert [name for name, _ in p.rejects()] == ["a.csv.gz"]
        assert p.q("select count(*) from @m") == [(0,)]
    else:
        assert "nothing was loaded" in p.output


def test_random_compressed_files_lose_nothing(p):
    """Compared with the same files uncompressed, which the exact parser reads. Half of them are
    regular, which must load completely; the others got a few quotes where they don't belong."""
    rng = random.Random(11)
    words = ["", "x", "two words", 'say "hi"', "a,b", "line\nbreak", "\n\n", "é", "5' 6", '7"']
    regular = set()
    for i in range(200):
        buffer = io.StringIO()
        # A misplaced quote and CRLF can mix line ends, which DuckDB's reader fails on.
        csv.writer(buffer, lineterminator=rng.choice(["\n", "\r\n"]) if i % 2 else "\n").writerows(
            [["h", "i", "j"]]
            + [
                [f"r{n}", rng.choice(words), rng.choice(words)]
                for n in range(rng.choice([1, 5, 60]))
            ]
        )
        text = buffer.getvalue()
        if i % 2:
            regular.add(f"{i:03}.csv")
        for _ in range(rng.choice([1, 1, 2, 3]) if not i % 2 else 0):
            at = rng.randrange(6, len(text) + 1)
            text = text[:at] + '"' + text[at:]
        p.file(f"plain/{i:03}.csv", text)
        p.file(f"gz/{i:03}.csv.gz", gzip.compress(data=text.encode()))
    select = "s.c1 AS a, s.c2 AS b, s.c3 AS c"
    p.model("plain", select, **BY_POSITION, fast_parser_min_kb=100)
    p.model("gz", select, **BY_POSITION)
    p.run()
    plain = p.ledger("plain", "event, rows_loaded, rows_rejected")
    packed = p.ledger("gz", "event, rows_loaded, rows_rejected")
    assert len(plain) == len(packed) == 200
    refused = {name[:-3] for name, row in packed.items() if row[0] == "reject"}
    assert 30 < len(refused) and not refused & regular
    for name, (_, loaded, rejected) in packed.items():
        if name[:-3] not in refused:
            assert loaded + rejected == sum(plain[name[:-3]][1:]), name
    for name in sorted(regular):
        assert plain[name] == ("load", packed[name + ".gz"][1], 0)


# ------------------------------------------------- line ends that are CR


@pytest.mark.parametrize("parser", PARSERS)
@pytest.mark.parametrize("by_position", [True, False])
def test_files_whose_lines_end_in_cr(p, parser, by_position):
    p.file("m/a.csv", "x,id,name,city,y\r0,1,n,c,9\r0,2,n,c,9\r")
    p.file("m/b.csv", 'x,id,name,city,y\r0,3,"a,\rb",c,9')
    if by_position:
        p.model("m", "s.c2 AS id, s.c3 AS name, s.c5 AS y", **BY_POSITION, **PARSERS[parser])
    else:
        p.model("m", "s.id, s.name, s.y", file_format=CSV, **PARSERS[parser])
    p.run()
    # In the third row, the exact parser reads the CR as a line end like the others.
    inside = "a,\rb" if parser == "large" else "a,\nb"
    assert p.q("select id, name, y from @m order by id") == [
        ("1", "n", "9"),
        ("2", "n", "9"),
        ("3", inside, "9"),
    ]
    assert p.ledger("m") == {"a.csv": (2, 0, None), "b.csv": (1, 0, None)}


@pytest.mark.parametrize("min_kb", [0, 100])
@pytest.mark.parametrize("by_position", [True, False])
def test_a_header_that_ends_in_cr_and_other_lines_in_lf(p, by_position, min_kb):
    """Skipping lines would skip rows, and the header would show data."""
    p.file("m/a.csv", "id,name\r1,secret\r2,secret\n3,secret\n")
    p.file("m/b.csv", 'id,"na\rme"\r\n4,x\r\n')
    if by_position:
        p.model("m", "s.c1 AS id", **BY_POSITION, fast_parser_min_kb=min_kb)
    else:
        p.model("m", "s.id", file_format=CSV, fast_parser_min_kb=min_kb)
    p.run()
    assert p.q("select id from @m") == [("4",)]
    ((name, reason),) = p.rejects()
    assert name == "a.csv" and "contains a carriage return" in reason
    assert "secret" not in p.output + reason


def test_a_line_end_inside_the_header(p):
    """DuckDB's reader counts lines differently there, and would load a part of the header."""
    p.file("m/a.csv.gz", gzip.compress(data=b'id,"na\r\nme"\r\n4,x\r\n'))
    p.file("m/b.csv.gz", gzip.compress(data=b'id,"na\nme"\n4,x\n'))
    p.file("m/c.csv.gz", gzip.compress(data=b'id,"na me"\n5,x\n'))
    p.model("m", "s.c1 AS id", **BY_POSITION)
    p.run()
    assert p.q("select id from @m") == [("5",)]
    assert [name for name, _ in p.rejects()] == ["a.csv.gz", "b.csv.gz"]


# ------------------------------------------------- headers with characters that don't belong


@pytest.mark.parametrize("parser", PARSERS)
@pytest.mark.parametrize("listed", [True, False])
def test_a_nul_byte_in_a_header_rejects_only_that_file(p, parser, listed):
    p.file("m/a.csv", "id,name,ci\0ty,city\n1,n,z,c\n")
    p.file("m/b.csv", rows("2,x,y"))
    columns = {"header_columns": ["id", "name", "city"]} if listed else {}
    p.model("m", NAMED, file_format=CSV, **PARSERS[parser], **columns)
    p.run()
    assert p.q("select id from @m") == [(2,)]
    assert p.rejects() == [("a.csv", "the header has a NUL byte; is the file UTF-16?")]


def test_control_characters_of_a_header_are_not_shown(p):
    bad = "e\x1b[2jv\u2028i\u202el\x07\x85"
    p.file("m/extra.csv", f"id,name,city,{bad}\n1,n,c,x\n", mtime=JAN)
    p.file("m/instead.csv", f"id,name,{bad}\n2,n,x\n", mtime=JAN + 1)
    p.file("m/alias.csv", f"id,name,{bad}2\n3,n,c\n", mtime=JAN + 2)
    p.model("m", NAMED, file_format=CSV, header_columns=["id", "name", ["city", bad + "2"]])
    p.model("n", NAMED, folder="m", file_format=CSV)
    p.run()
    shown = p.ledger("m", "layout") | dict(p.rejects("m")) | dict(p.rejects("n"))
    log = "\n".join(line for line in p.output.split("\n") if line.startswith(("m: ", "n: ")))
    assert log.count("e[2jv il") == 5
    text = log + "".join(str(value) for value in shown.values())
    assert shown["alias.csv"] and p.ledger("m", "layout")["extra.csv"][0].endswith(
        "extra: e[2jv il"
    )
    for character in "\x07\x85\u2028\u202e":
        assert character not in text
    assert "\x1b[2j" not in text


def test_an_enforced_contract_is_not_ignored_without_a_word(p):
    p.file("m/a.csv", rows("1,x,y"))
    p.model("m", NAMED, file_format=CSV)
    p.run()
    assert "enforced contract" not in p.output
    (p.dir / "models/m.yml").write_text(
        data="models:\n- name: m\n  config: {contract: {enforced: true}}\n"
        "  columns:\n  - {name: id, data_type: varchar}\n"
    )
    p.run()
    assert "WARNING: the enforced contract is ignored" in p.output

"""file_ingest: every CSV shape, by both parsers and against independent readers."""

import csv
import gzip
import io
import random

import pytest

from tests.functional.file_ingest.snowflake_casts import ALSO_ACCEPTED, CASTS, SESSION_TIME_ZONE
from tests.functional.file_ingest.support import ALL3, BY_POSITION, CSV, JAN, abc

IRREGULAR = {
    "ragged": (
        "h\r\n1,2,3\r\n4,5\r\n6,7,8,9\r\n",
        [(1, "1", "2", "3"), (2, "4", "5", None), (3, "6", "7", "8")],
        "fast",
    ),
    "quotes": (
        'h\n"q ""x"" y","multi\r\nline, z",3\n"",5" pipe,"a\n\nb"\n',
        [(1, 'q "x" y', "multi\r\nline, z", "3"), (2, None, '5" pipe', "a\n\nb")],
        "exact",
    ),
    "quoted_newlines": (
        'h\n"q ""x"" y","multi\r\nline, z",3\n"","","a\n\nb"\n',
        [(1, 'q "x" y', "multi\r\nline, z", "3"), (2, None, None, "a\n\nb")],
        "fast",
    ),
    "header_only": ("a,b,c\n", [], "fast"),
    "header_no_newline": ("a,b,c", [], "exact"),
    "no_last_newline": ("h\n1,2,3\n4,5", [(1, "1", "2", "3"), (2, "4", "5", None)], "fast"),
    "bom": ("\ufeffh\n1,2,3\n", [(1, "1", "2", "3")], "fast"),
    "crlf_header_lf_rows": (
        "h\r\n1,2,3\n4,5,6\n",
        [(1, "1", "2", "3"), (2, "4", "5", "6")],
        "fast",
    ),
    "mixed_newlines": (
        'h\n1,2,3\r\n"4",5,6\n7,8,"9"\r\n',
        [(1, "1", "2", "3"), (2, "4", "5", "6"), (3, "7", "8", "9")],
        "exact",
    ),
    "blank_line": ("h\n1,2,3\n\n4,5,6\n", [(1, "1", "2", "3"), (3, "4", "5", "6")], "exact"),
    "trailing_blank_lines": ("h\n1,2,3\n\n\n", [(1, "1", "2", "3")], "fast"),
    "empty_fields": ('h\n,,\n"",x,\n', [(1, None, None, None), (2, None, "x", None)], "fast"),
    "newline_header": ('"h\n1",x\n1,2,3\n', [(1, '1"', "x", None), (2, "1", "2", "3")], "exact"),
    "space_before_quote": ('h\n1, "2",3\n', [(1, "1", ' "2"', "3")], "exact"),
}


@pytest.mark.parametrize("min_kb", [0, 100])
@pytest.mark.parametrize("name", IRREGULAR)
def test_csv_shape(p, name, min_kb):
    text, rows, parser = IRREGULAR[name]
    p.file("m/a.csv", text)
    p.model("m", ALL3, **BY_POSITION, fast_parser_min_kb=min_kb)
    p.run()
    assert abc(p) == rows
    parser = "exact" if min_kb else parser
    assert p.ledger("m", "rows_loaded, rows_rejected, parser") == {"a.csv": (len(rows), 0, parser)}


@pytest.mark.parametrize(
    "fmt",
    [{}, {"trim_space": True}, {"trim_space": True, "null_if": ["", "a"]}, {"null_if": ["a"]}],
)
def test_both_parsers_agree_on_random_text(p, fmt):
    """Whatever the classifier lets DuckDB's reader have, the exact parser must read the same
    way."""
    rnd = random.Random(7)
    pieces = [
        "a",
        "b",
        " ",
        ",",
        ",",
        '"',
        '""',
        '"a"',
        '" a"',
        '"b,c"',
        '"x\ny"',
        "\n",
        "\n",
        "\r\n",
        "\r",
        "\\",
        "é",
        "\u00a0",
        " \r\n",
    ]
    regular = ["a", "b c", "", '"a"', '" b"', '"b,c"', '"x""\ny"', '""', " a", "a ", "\u00a0", "é"]
    for i in range(3000):
        if i % 2:
            text = "h\n" + "".join(rnd.choices(population=pieces, k=rnd.randint(1, 12)))
        else:
            nl, some = rnd.choice(["\n", "\r\n"]), rnd.sample(population=regular, k=3)
            text = "h\n" + nl.join(
                ",".join(rnd.choices(population=some, k=rnd.randint(1, 5)))
                for _ in range(rnd.randint(1, 6))
            )
        p.file(f"m/{i}.csv", text)
    for name, kb in (("m", 0), ("e", 100)):
        p.model(
            name,
            "s.metadata_filename AS f, " + ALL3,
            folder="m",
            match_columns="position",
            file_format={**CSV, **fmt},
            fast_parser_min_kb=kb,
        )
    p.run()
    assert (
        p.q("select count(*) from (from @m except all from @e)")
        == p.q("select count(*) from (from @e except all from @m)")
        == [(0,)]
    )
    used = dict(
        p.q(
            f"select parser, count(*) from @file_ingest_ledger where target = '{p.schema}.m' "
            "and event = 'load' group by 1"
        )
    )
    assert (
        used["fast"] > 300
        and used["exact"] > 300
        and (used.get("fast_trim", 0) > 100 or "trim_space" not in fmt)
    ), used
    assert p.q(
        "select count(distinct rejected) from (select file_name, max(rows_rejected) as "
        "rejected, min(rows_rejected) as least from "
        "@file_ingest_ledger where event = 'load' group by 1) where rejected <> least"
    ) == [(0,)]


def test_malformed_rows_are_rejected_and_the_rest_is_kept(p):
    p.file("m/a.csv", 'h\n1,"abc"def,3\n2,ok,3\n3,"x\\"y",3\n4,ok,3\n5,"unterminated,3\n6,x,y\n')
    p.model("m", ALL3, **BY_POSITION)
    p.run()
    assert abc(p) == [(2, "2", "ok", "3"), (4, "4", "ok", "3"), (6, "6", "x", "y")]
    assert p.ledger("m") == {"a.csv": (3, 3, "row 1: malformed quoted field")}


def test_zero_byte_files_and_an_empty_prefix_are_fine(p):
    p.file("m/zero.csv", "")
    p.model("m", ALL3, **BY_POSITION)
    p.model("none", ALL3, **BY_POSITION)
    p.run()
    assert abc(p) == [] and abc(p, model="none") == [] and p.ledger("m") == {}
    p.file("m/zero.csv", "h\n1,2,3\n", mtime=JAN)
    p.run()
    assert abc(p) == [(1, "1", "2", "3")]


@pytest.mark.parametrize("delimiter", ["\t", "|", ","])
@pytest.mark.parametrize("skip", [0, 37])
def test_delimiters_and_headers(p, delimiter, skip):
    head = "".join(f'line {i} "with quotes", and\t|\n' if i % 3 else "\n" for i in range(skip))
    p.file(
        "m/a.csv",
        head
        + delimiter.join(["1", '"a%sb"' % delimiter, "x"])
        + "\n"
        + delimiter.join(["2", "y"])
        + "\n",
    )
    p.model(
        "m",
        ALL3,
        match_columns="position",
        file_format={**CSV, "delimiter": delimiter, "skip_header": skip},
    )
    p.run()
    assert abc(p) == [(1, "1", f"a{delimiter}b", "x"), (2, "2", "y", None)]


def test_trim_space_keeps_spaces_inside_quotes(p):
    fmt = {**CSV, "trim_space": True}
    p.file("m/both.csv", 'h\n a ," b ", "c" \n', mtime=JAN)  # both kinds: exact
    p.file("m/inside.csv", 'h\na," b ","c"\n', mtime=JAN)  # nothing to trim: fast
    p.file(
        "m/outside.csv", 'h\n a ,"b",   \n', mtime=JAN
    )  # nothing trimming would spoil: fast_trim
    p.model("m", ALL3, match_columns="position", file_format=fmt)
    p.run()
    assert abc(p) == [(1, "a", " b ", "c"), (1, "a", " b ", "c"), (1, "a", "b", None)]
    assert {k: v[0] for k, v in p.ledger("m", "parser").items()} == {
        "both.csv": "exact",
        "inside.csv": "fast",
        "outside.csv": "fast_trim",
    }


@pytest.mark.parametrize("min_kb", [0, 100])
def test_trim_space_keeps_blanks_before_a_crlf(p, min_kb):
    """Seen in Snowflake: an unquoted last field keeps its trailing blanks when the line ends in
    CRLF."""
    p.file("m/crlf.csv", "h\r\n a , b , c \r\nd ,e \r\n f ,g,   \r\nh,i, j ", mtime=JAN)
    p.file("m/lf.csv", "h\n a , b , c \nd ,e \n", mtime=JAN + 1)
    p.file("m/quoted.csv", 'h\r\n a ,"b "," c " \r\n', mtime=JAN + 2)
    p.file("m/nbsp.csv", "h\n\u00a0a\u00a0 , b,c\n", mtime=JAN + 3)
    p.model(
        "m",
        "s.metadata_file_last_modified AS t, " + ALL3,
        match_columns="position",
        file_format={**CSV, "trim_space": True},
        fast_parser_min_kb=min_kb,
    )
    p.run()
    assert p.q("select n, a, b, c from @m order by t, n") == [
        (1, "a", "b", "c "),
        (2, "d", "e ", None),
        (3, "f", "g", None),
        (4, "h", "i", "j"),
        (1, "a", "b", "c"),
        (2, "d", "e", None),
        (1, "a", "b ", " c "),
        (1, "\u00a0a\u00a0", "b", "c"),
    ]
    assert p.ledger("m", "parser")["crlf.csv"] == ("exact",) and p.ledger("m", "parser")[
        "lf.csv"
    ] == ("exact" if min_kb else "fast_trim",)


def test_trim_space_in_a_large_file(p):
    """Large files once went to a parser that also trimmed inside quotes. The defaults must not do
    that."""
    pad = "x" * 1000
    p.file("m/quoted.csv", "h\n" + f'1," b ","{pad}"\n' * 70_000, mtime=JAN)
    p.file("m/crlf.csv", "h\r\n" + f'"1"," b {pad}",c \r\n' * 70_000, mtime=JAN + 1)
    assert min(f.stat().st_size for f in (p.host / "m").iterdir()) > 64_000_000
    p.model(
        "m",
        "s.metadata_filename AS f, s.metadata_file_row_number AS n, s.c1 AS a, left(s.c2, 3) "
        "AS b, right(s.c3, 2) AS c",
        match_columns="position",
        file_format={**CSV, "trim_space": True},
        batch_max_mb=100,
    )
    p.run()
    assert p.q(
        "select parse_filename(f), a, b, c, count(*), max(n) from @m group by all order by 1"
    ) == [
        ("crlf.csv", "1", " b ", "c ", 70_000, 70_000),
        ("quoted.csv", "1", " b ", "xx", 70_000, 70_000),
    ]
    assert {k: v[0] for k, v in p.ledger("m", "parser").items()} == {
        "quoted.csv": "fast",
        "crlf.csv": "exact",
    }
    assert "WARNING" not in p.output


def test_the_log_says_when_files_could_not_be_checked(p):
    p.file("m/a.csv", 'h\n1," b ",c\n2,b,c\n')
    p.file("m/b.csv.gz", gzip.compress(b'h\n3," b ",c\n'))
    p.model(
        "m",
        ALL3,
        match_columns="position",
        file_format={**CSV, "trim_space": True},
        exact_parser_max_mb=0,
    )
    p.run()
    assert (
        "2 file(s), compressed or over 0 MB (exact_parser_max_mb), were read without checking"
        in p.output
    )
    assert "trim_space trimmed 2 row(s) in them" in p.output
    p.model("m", ALL3, match_columns="position", file_format={**CSV, "trim_space": True})
    p.run("--full-refresh")
    assert "1 file(s), compressed" in p.output and "trim_space trimmed 1 row(s) in them" in p.output
    assert p.q("select b from @m where a = '1'") == [(" b ",)]
    (p.host / "m/a.csv").unlink()
    p.file("m/b.csv.gz", gzip.compress(b"h\n3,b,c\n"))
    p.run("--full-refresh")
    assert "1 file(s), compressed" in p.output and "trimmed" not in p.output


def test_null_if(p):
    p.file("m/a.csv", 'h\nNone,"None",\n"",\\N,x\n')
    p.file("d/a.csv", 'h\nNone,"",\n"",\\N,x\n')
    p.model("m", ALL3, match_columns="position", file_format={**CSV, "null_if": "None"})
    p.model(
        "d",
        ALL3,
        match_columns="position",
        file_format={k: v for k, v in CSV.items() if k != "null_if"},
    )
    p.run()
    assert abc(p) == [(1, None, None, None), (2, "", "\\N", "x")]
    assert abc(p, model="d") == [(1, "None", "", None), (2, "", None, "x")]


def test_casts_to_dates_and_times_read_what_snowflake_reads(p):
    texts = [t for t in CASTS if t]
    p.file("m/a.csv", "h\n" + "".join(f'"{t}"\n' for t in texts))
    hook = f"SET SESSION TimeZone = '{SESSION_TIME_ZONE}'"
    types = ["DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIME"]
    p.model(
        "m",
        "s.metadata_file_row_number AS n, "
        + ", ".join(f"TRY_CAST(s.c1 AS {t}) AS t{i}" for i, t in enumerate(types)),
        **BY_POSITION,
        pre_hook=hook,
    )
    for i, t in enumerate(types):
        p.model(
            f"strict{i}",
            f"s.metadata_file_row_number AS n, CAST(NULLIF(TRIM(s.c1), 'zz') AS {t}) AS x",
            folder="m",
            **BY_POSITION,
            on_load_error="skip_row",
            pre_hook=hook,
        )
    p.run()
    text = "rtrim(rtrim(strftime({}, '%Y-%m-%d %H:%M:%S.%f'), '0'), '.')"
    got = p.q(
        f"select t0::varchar, {text.format('t1')}, "
        f"{text.format(chr(40) + 't2 at time zone ' + chr(39) + 'UTC' + chr(39) + chr(41))}, "
        "t3::varchar from @m order by n"
    )
    assert {t: g for t, g in zip(texts, got) if t not in ALSO_ACCEPTED} == {
        t: CASTS[t] for t in texts if t not in ALSO_ACCEPTED
    }
    for i in range(4):  # a value that can't be read rejects its row
        loaded = {texts[n - 1] for (n,) in p.q(f"select n from @strict{i}")}
        assert loaded - ALSO_ACCEPTED == {
            t for t in texts if CASTS[t][i] is not None and t not in ALSO_ACCEPTED
        }, types[i]


def test_unreadable_date_aborts_and_parsed_dates_are_left_alone(p):
    p.file("m/a.csv", "h\n1/5/2024 9:08:07,1/5/2024 9:08 PM,2024-01-05\n")
    p.model(
        "m",
        "CAST(s.c1 AS TIMESTAMP) AS a, CAST(STRPTIME(s.c2, '%m/%d/%Y %I:%M %p') AS TIMESTAMP) "
        "AS b, CAST(a AS DATE) AS d, CAST(s.c3 AS DATE) AS e, CAST(NULL AS DATE) AS f",
        **BY_POSITION,
    )
    p.run()
    assert p.q("select a::varchar, b::varchar, d::varchar, e::varchar, f from @m") == [
        ("2024-01-05 09:08:07", "2024-01-05 21:08:00", "2024-01-05", "2024-01-05", None)
    ]
    p.model("bad", "CAST(s.c2 AS TIMESTAMP) AS b", folder="m", **BY_POSITION, on_load_error="abort")
    assert "not a timestamp" in p.run("--select", "bad", ok=False)


def test_encodings(p):
    p.file("latin/a.csv", "h\ncaf\xe9,\x80\xff,ok\n".encode("latin-1"))
    bad = b"h\ncaf\xe9 x,\xc3\xa9\xf0\x9f\x98\x80,3\nok,ok,\xff\nok,ok,ok\n"
    p.file("rep/a.csv", bad)
    p.file("rej/a.csv", bad)
    p.model("latin", ALL3, match_columns="position", file_format={**CSV, "encoding": "ISO-8859-1"})
    p.model(
        "rep",
        ALL3,
        match_columns="position",
        file_format={**CSV, "replace_invalid_characters": True},
    )
    p.model("rej", ALL3, **BY_POSITION)
    p.run()
    assert abc(p, model="latin") == [(1, "caf\xe9", "\x80\xff", "ok")]
    assert abc(p, model="rep") == [
        (1, "caf\ufffd x", "\xe9\U0001f600", "3"),
        (2, "ok", "ok", "\ufffd"),
        (3, "ok", "ok", "ok"),
    ]
    assert abc(p, model="rej") == [(3, "ok", "ok", "ok")]
    assert p.ledger("rej") == {"a.csv": (1, 2, "row 1: invalid UTF-8")}


def test_a_broken_sequence_becomes_one_replacement_character(p):
    """As in Snowflake, and as Unicode recommends. Python's decoder follows the same rule."""
    rng = random.Random(3)
    pool = [
        b"a",
        b"\x80",
        b"\xbf",
        b"\xc1",
        b"\xc3",
        b"\xe0",
        b"\xe2",
        b"\xed",
        b"\xf0",
        b"\xf1",
        b"\xf4",
        b"\xf5",
        b"\xff",
        b"\x90",
        b"\xa0",
        "é€😀".encode(),
    ]
    rows = [b"".join(rng.choice(pool) for _ in range(rng.randrange(1, 9))) for _ in range(5000)] + [
        b"\xe2\x80",
        b"\xf0\x9f\x98",
        b"\xed\xa0\x80",
        b"\xe2\x80x",
    ]
    p.file("m/a.csv", b"h\n" + b"\n".join(b"1," + r for r in rows))
    p.model(
        "m", ALL3, match_columns="position", file_format={**CSV, "replace_invalid_characters": True}
    )
    p.run()
    assert [r[0] for r in p.q("select b from @m order by n")] == [
        r.decode("utf-8", "replace") for r in rows
    ]


def test_escape_unenclosed_field_and_no_quote_character(p):
    p.file("m/a.csv", 'h\na\\,b,c:\\\\new,"q\\n"\n')
    p.file("raw/a.csv", 'h\n"a,b",c\n')
    p.model(
        "m", ALL3, match_columns="position", file_format={**CSV, "escape_unenclosed_field": "\\"}
    )
    p.model(
        "raw",
        ALL3,
        match_columns="position",
        file_format={"type": "csv", "skip_header": 1, "null_if": ""},
    )
    p.run()
    assert abc(p) == [(1, "a,b", "c:\\new", "q\\n")]
    assert abc(p, model="raw") == [(1, '"a', 'b"', "c")]


def test_large_and_compressed_files_use_duckdbs_reader(p):
    p.file("m/a.csv", 'h\n1,"abc"def,3\n2,ok,3\n3,"m\nl",z\n4,a,b,c,d\n')
    p.file("m/b.csv.gz", gzip.compress(b"h\n5,x,y\n"))
    p.model("m", ALL3, **BY_POSITION, exact_parser_max_mb=0)
    p.run()
    assert abc(p, order="a") == [
        (1, "2", "ok", "3"),
        (2, "3", "m\nl", "z"),
        (3, "4", "a", "b"),
        (1, "5", "x", "y"),
    ]
    assert p.ledger("m", "rows_loaded, rows_rejected, first_error, parser") == {
        "a.csv": (3, 1, "line 2: UNQUOTED VALUE", "large"),
        "b.csv.gz": (1, 0, None, "large"),
    }


def test_random_files_match_pythons_csv_reader(p):
    """Independent oracle: many files, several batches and read slices, row numbers included."""
    rng = random.Random(7)
    words = ["", "x", "two words", 'say "hi"', "a,b", "line\nbreak", "é", "5' 6", "-1.50", "None"]
    want = []
    for i in range(60):
        rows = [
            [rng.choice(words) for _ in range(rng.choice([1, 2, 3, 3, 3, 5]))]
            for _ in range(rng.choice([0, 1, 40, 3000]))
        ]
        buf = io.StringIO()
        csv.writer(
            buf,
            quoting=rng.choice([csv.QUOTE_ALL, csv.QUOTE_MINIMAL]),
            lineterminator=rng.choice(["\n", "\r\n"]),
        ).writerows([["h"]] + rows)
        p.file(f"m/f{i:02}.csv", buf.getvalue(), mtime=JAN + i)
        for n, r in enumerate(
            list(csv.reader(io.StringIO(buf.getvalue(), newline="")))[1:], start=1
        ):
            want.append(
                (f"f{i:02}.csv", n, *[(r[k] if k < len(r) else "") or None for k in range(3)])
            )
    p.model(
        "m",
        ALL3.replace("s.metadata_filename", "right(s.metadata_filename, 7)"),
        **BY_POSITION,
        batch_max_files=17,
    )
    p.run()
    assert len(want) > 20000
    assert p.q("select * from @m order by file_name, n") == want
    assert p.q(
        "select sum(rows_loaded), sum(rows_rejected), count(*) from @file_ingest_ledger where "
        "event = 'load'"
    ) == [(len(want), 0, 60)]

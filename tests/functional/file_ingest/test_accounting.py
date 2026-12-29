"""file_ingest: every record of a file becomes a row, a rejected row, or a reason to leave the file
out. One check at the end of each batch counts them, whichever parser read the file."""

import bz2
import gzip
import random
import re

import pytest

from tests.functional.file_ingest.support import BY_POSITION, CSV, JAN, PARSERS

NAMED = "s.metadata_filename AS file_name, CAST(s.id AS BIGINT) AS id, s.name AS name, s.city AS b"
READERS = [*PARSERS, "gz"]


def load(p, reader: str, body: str | bytes, /, **config) -> dict:
    """Load a.csv with the given parser, next to a good file; the ledger."""
    data = body if isinstance(body, bytes) else body.encode()
    name = "m/a.csv.gz" if reader == "gz" else "m/a.csv"
    p.file(name, gzip.compress(data) if reader == "gz" else data, mtime=JAN)
    p.file("m/good.csv", "id,name,city\n100,x,y\n", mtime=JAN + 1)
    config = {"file_format": CSV, **PARSERS.get(reader, {}), **config}
    p.model("m", config.pop("select", NAMED), **config)
    p.run()
    ledger = p.ledger("m", "event, rows_loaded, rows_rejected, first_error")
    assert ledger["good.csv"][:3] == ("load", 1, 0)
    return ledger[name[2:]]


# ------------------------------------------------- line ends


@pytest.mark.parametrize("by_position", [True, False])
@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize(
    "body, good",
    [
        ("1,a,b\r2,c,d\r3,e,f\r4,g,h\r", []),
        ("1,a,b\n2,c,d\r3,e,f\n4,g,h\n", [1, 4]),
        ("1,a,b\r\n2,c,d\r3,e,f\r\n4,g,h", [1, 4]),
        ("1,a\ra,b\n2,c,d\n", [2]),
    ],
)
def test_a_cr_that_ends_no_line_is_never_a_silent_loss(p, body, good, reader, by_position):
    select = "s.metadata_filename AS file_name, CAST(s.c1 AS BIGINT) AS id, s.c2 AS name, s.c3 AS b"
    config = {"select": select, "match_columns": "position"} if by_position else {}
    event, loaded, rejected, error = load(p, reader, "id,name,city\n" + body, **config)
    if reader in ("large", "gz"):  # DuckDB's strict reader fails on the file
        assert (event, loaded, rejected) == ("reject", 0, 0) and error
        good = []
    else:
        assert (event, loaded) == ("load", len(good)) and rejected >= 2, error
        assert "carriage return" in error
    assert [r[0] for r in p.q("select id from @m order by id")] == [*good, 100]


# ------------------------------------------------- files that a reader fails on


@pytest.mark.parametrize("kind", ["csv", "json"])
@pytest.mark.parametrize("damage", ["truncated", "not gzip", "syntax", "bz2"])
def test_a_damaged_compressed_file_costs_only_itself(p, kind, damage):
    lines = [f'{{"id":{i}}}' if kind == "json" else str(i) for i in range(3000)]
    text = "\n".join(lines if kind == "json" else ["id", *lines]) + "\n"
    broken = {
        "truncated": gzip.compress(text.encode())[:-200],
        "not gzip": text.encode(),
        "syntax": gzip.compress((text + ('{"id":' if kind == "json" else '5"\r6\r\n')).encode()),
        "bz2": bz2.compress(text.encode()),
    }[damage]
    bad = f"bad.{kind}.{'bz2' if damage == 'bz2' else 'gz'}"
    for i in range(5):
        p.file(f"m/{i}.{kind}.gz", gzip.compress(text.encode()), mtime=JAN + i)
    p.file(f"m/{bad}", broken, mtime=JAN + 2)
    select = "s.c1 ->> '$.id' AS id" if kind == "json" else "s.id AS id"
    p.model("m", select, file_format={"type": "json"} if kind == "json" else CSV)
    p.run()
    assert [name for name, _ in p.rejects()] == [bad]
    assert p.q("select count(*), count(distinct id) from @m") == [(15000, 3000)]
    p.model(
        "m",
        select,
        file_format={"type": "json"} if kind == "json" else CSV,
        on_load_error="abort",
    )
    p.run("--full-refresh", ok=False)
    assert p.q("select count(*) from @m") == [(15000,)]


# ------------------------------------------------- quotes after blanks


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
@pytest.mark.parametrize("last", ['5, "Bob,Rome', '5,Bob, "', '5,  "x, ",Rome', '5, "Bob"x,Rome'])
@pytest.mark.parametrize("end", ["", "\n"])
def test_a_quote_after_a_blank_in_the_last_record(p, last, end, on_load_error):
    p.file("m/a.csv.gz", gzip.compress(f"id,name,city\n4,Al,Oslo\n{last}{end}".encode()))
    p.model("m", NAMED, file_format=CSV, on_load_error=on_load_error)
    p.run(ok=on_load_error == "skip_row")
    if on_load_error == "abort":
        assert "Error in model m" in p.output
    else:
        _, _, rejected, _ = p.ledger("m", "event, rows_loaded, rows_rejected, first_error")[
            "a.csv.gz"
        ]
        assert rejected or p.rejects()
        assert p.q("select count(*) from @m where id = 5") == [(0,)]


def test_a_good_quote_after_a_blank_is_read(p):
    event, loaded, rejected, _ = load(p, "gz", 'id,name,city\n4, "Al, B", "Oslo"\n5, "", "x"\n')
    assert (event, loaded, rejected) == ("load", 2, 0)
    assert p.q("select name, b from @m where id = 4") == [("Al, B", "Oslo")]


def test_trim_space_never_moves_a_value_of_a_compressed_file(p):
    trim = {"file_format": {**CSV, "trim_space": True}}
    event, *_, error = load(p, "gz", 'id,name,city\n4,  "Al, B",Oslo\n5,x,y\n', **trim)
    assert event == "reject" and "blanks" in error


# ------------------------------------------------- the check itself


CHECK = "{%- do _fi_check_records(tmp, batch, read['rejects']) -%}"
CHANGES = {
    "lost": 'delete from " ~ tmp ~ "out where rowid = (select max(rowid) from " ~ tmp ~ "out '
    "where __fi_file like '%/a.%')",
    "first lost": 'delete from " ~ tmp ~ "out where rowid = (select min(rowid) from " ~ tmp ~ "out '
    "where __fi_file like '%/a.%')",
    "twice": 'insert into " ~ tmp ~ "out from " ~ tmp ~ "out '
    "where __fi_file like '%/a.%' limit 1",
    "uncounted": "update \" ~ tmp ~ \"plan set records = null where url like '%/a.%'",
}


@pytest.mark.parametrize("reader", [*READERS, "json", "stream", "json.gz"])
@pytest.mark.parametrize("change", CHANGES)
def test_a_row_that_a_parser_loses_or_repeats_rejects_its_file(p, reader, change):
    """Whatever the reason: here the rows are changed between the parser and the check."""
    p.change_macro(CHECK, '{%- do run_query("' + CHANGES[change] + '") -%}' + CHECK)
    if reader in READERS:
        event, loaded, _, error = load(p, reader, "id,name,city\n1,a,b\n2,c,d\n3,e,f\n")
    else:
        glue = "" if reader == "stream" else "\n"
        body = glue.join(f'{{"id":{i}}}' for i in (1, 2, 3)).encode()
        name = "a.json.gz" if reader == "json.gz" else "a.json"
        p.file(f"m/{name}", gzip.compress(body) if reader == "json.gz" else body)
        p.file("m/good.json", '{"id":100}')
        p.model("m", "s.c1 ->> '$.id' AS id", file_format={"type": "json"})
        p.run()
        event, loaded, error = p.ledger("m", "event, rows_loaded, first_error")[name]
    assert (event, loaded) == ("reject", 0) and error
    assert p.q("select count(*) from @m") == [(1,)]
    p.restore_macro()
    p.run()  # and the next run loads it
    assert p.q("select count(*) from @m") == [(4,)]


@pytest.mark.parametrize("quote", ['"', "'"])
@pytest.mark.parametrize("skip", [0, 1])
def test_the_count_of_a_regular_file_is_right_however_it_ends(p, skip, quote):
    """A wrong count would reject a good file."""
    q, want = quote, {}
    for nl in ("\n", "\r\n"):
        rows = [
            f"1,{q}a{nl}{nl}b{q}",
            f"{q}{q},{q}x{q}{q}y{nl}{q}",
            f"3,{q}{nl}{q}",
            f"{q}z{nl}{q}",
        ]
        for count in range(5):
            for blank in range(4):
                name = f"{len(nl)}{count}{blank}.csv"
                text = ("h" + nl) * skip + nl.join(rows[:count]) + nl * blank
                p.file(f"m/{name}", text)
                if text:
                    want[name] = count
    p.model(
        "m",
        "s.c1, s.c2",
        **{**BY_POSITION, "file_format": {**CSV, "skip_header": skip, "quote": q}},
    )
    p.run()
    assert not p.rejects()
    got = p.ledger("m", "parser, rows_loaded")
    assert {name: rows for name, (_, rows) in got.items()} == want
    assert sum(parser == "fast" for parser, _ in got.values()) > len(want) / 2


# ------------------------------------------------- lines above the data


#: Is a quote of the line closed, left open, or are there none?
PREAMBLES = {
    "closed": '"Notice, use only in compliance, with rules.,"',
    "closed2": '"Notice","by ""us""",,',
    "open": 'Notice, use only.,"',
    "open2": 'The 5" rule, use only.,"',
    "one": 'Notice "of rules',
    "none": "Notice",
    "wide": "Notice,,,,,,",
}


def regular_rows(count: int) -> str:
    return "".join(f'"{i}","n, {i}","c {i}"\r\n' for i in range(1, count + 1))


@pytest.mark.parametrize("by_name", [True, False])
@pytest.mark.parametrize("reader", READERS)
def test_a_skipped_line_never_reaches_into_the_data(p, reader, by_name):
    """DuckDB's own skip lost up to all rows of such files."""
    files = {
        f"{name}{len(bom)}": f'{bom}{line}\r\n"id","name, first","city"\r\n'
        for name, line in PREAMBLES.items()
        for bom in ("", "\ufeff")
    }
    for name, top in files.items():
        data = (top + regular_rows(3000)).encode()
        end = ".gz" if reader == "gz" else ""
        p.file(f"m/{name}.csv{end}", gzip.compress(data) if end else data)
    file = "s.metadata_filename AS f, s.metadata_file_row_number AS n, "
    p.model(
        "m",
        file + ('s.id AS id, s."Name, First" AS b' if by_name else "s.c1 AS id, s.c2 AS b"),
        file_format={**CSV, "skip_header": 2},
        **({} if by_name else {"match_columns": "position"}),
        **PARSERS.get(reader, {}),
    )
    p.run()
    assert not p.rejects()
    bad = "count(*) filter (b <> 'n, ' || id or n <> id::int)"
    got = p.q(f"select count(*), count(distinct id), min(id::int), {bad} from @m group by f")
    assert got == [(3000, 3000, 1, 0)] * len(files)


@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
def test_blank_lines_above_the_data_of_a_compressed_file(p, on_load_error):
    """A CRLF in a file with LF looks like one: then nobody knows where the data starts."""
    data = "id,name,city\n1,x,y\n2,x,y\n"
    p.file("m/a.csv.gz", gzip.compress(f'Notice, only.,"\n\n{data}'.encode()))
    config = {"file_format": {**CSV, "skip_header": 3}, "on_load_error": on_load_error}
    p.model("m", "s.c1 AS id", match_columns="position", **config)
    p.run()
    assert p.q("select id from @m order by id") == [("1",), ("2",)]
    p.file("m/c.csv.gz", gzip.compress(f"Notice\n\n{data}".encode()))
    p.run()
    assert p.q("select id from @m order by id") == [("1",), ("1",), ("2",), ("2",)]
    for top in ('Notice, only.,"\nof\r\n', "\n,,,\r\n"):
        p.file("m/b.csv.gz", gzip.compress((top + data).encode()))
        p.run(ok=on_load_error == "skip_row")
        assert p.q("select count(*) from @m") == [(4,)]
        if on_load_error == "skip_row":
            assert "others in CRLF" in p.rejects()[-1][1]


@pytest.mark.parametrize("reader", READERS)
def test_a_one_line_header_with_a_delimiter_in_a_name(p, reader):
    for bom in ("", "\ufeff"):
        data = (f'{bom}"i, d","name","city"\r\n' + regular_rows(3000)).encode()
        end = ".gz" if reader == "gz" else ""
        p.file(f"m/{len(bom)}.csv{end}", gzip.compress(data) if end else data)
    p.model("m", 's."I, D" AS id, s.name AS b', file_format=CSV, **PARSERS.get(reader, {}))
    p.run()
    assert not p.rejects() and p.q("select count(*), count(distinct id) from @m") == [(6000, 3000)]


@pytest.mark.parametrize("reader", ["fast", "large"])
def test_the_count_notices_rows_lost_at_the_start(p, reader):
    """With DuckDB's own skip, which loses them."""
    text = PREAMBLES["closed"] + '\r\n"id","name","city"\r\n' + regular_rows(3000)
    p.file("m/a.csv", "\ufeff" + text)
    p.change_macro(
        'header = false, delim = " ~ _fi_str(f',
        'header = false, skip = 2, delim = " ~ _fi_str(f',
        "where b.url = r.url and p.url = r.url and r.rowid <",
        "where false and r.rowid <",
    )
    config = {"file_format": {**CSV, "skip_header": 2}, **PARSERS[reader]}
    p.model("m", NAMED, **config)
    p.run()
    assert len(p.rejects()) == 1 and p.q("select count(*) from @m") == [(0,)]


# ------------------------------------------------- data above a header


def test_header_search_does_not_drop_data_above_the_header(p):
    p.file("m/a.csv", "1,x,y\n2,x,y\nid,name,city\n3,x,y\n", mtime=JAN)
    p.file("m/b.csv", "Report of January,,\n\nid,name,city\n4,x,y\n", mtime=JAN + 1)
    p.model("m", NAMED, file_format=CSV, header_columns=["id", "name", "city"], header_search=4)
    p.run()
    assert [name for name, _ in p.rejects()] == ["a.csv"]
    assert p.q("select id from @m") == [(4,)]


# ------------------------------------------------- random files


def _random_csv(rng, above):
    """A CSV file of records 'k<n>e,<text>,...,k<n>z': whatever a parser makes of it, it can't lose
    a record, or the end of one, without losing a key."""
    ends = rng.choice(
        [["\n"], ["\r\n"], ["\r"], ["\n", "\r\n"], ["\n", "\r"], ["\n", "\r\n", "\r"]]
    )
    words = ["", "x", "two w", "é", "5' 6", " x", "x ", "  "]
    quoted = ['"a,b"', '"say ""hi"""', '"l\nb"', '"l\r\nb"', '"l\rb"', '""', '" x "']
    odd = [
        '"',
        ' "',
        '  "x',
        'x"y',
        ' "x"',
        '"x" ',
        '  "a,b"',
        ' "a,b"',
        '"x"y',
        '""x',
        "\r",
        '"\n',
    ]
    pool = rng.choice([words, words + quoted, words + quoted + odd, words * 9 + quoted + odd[:3]])
    text = rng.choice(["", "", "\ufeff"])
    top = ["Notice", 'a,"b, c"', '"a, b,"', 'a, b,"', '5" b,"', '"', ",,,,,,"]
    top += [""] if "\r" not in ends else []  # CR and LF with nothing between them are one line end
    for _ in range(above):
        text += rng.choice(top)
        text += rng.choice(ends)
    text += "h,i,j,l" + rng.choice(ends)
    for n in range(rng.choice([1, 2, 3, 8, 30])):
        middle = [rng.choice(pool) for _ in range(rng.choice([2, 2, 2, 2, 1, 3]))]
        last = rng.choice(["", "", "", "", ' "', '"', " "]) if len(pool) > 20 else ""
        fields = [f"k{n}e", *middle, f"{last}k{n}z"]
        text += ",".join(fields) + rng.choice(ends) * rng.choice([1, 1, 1, 1, 2])
    return text if rng.random() < 0.7 else text.rstrip("\r\n")


@pytest.mark.parametrize("above", [0, 2])
@pytest.mark.parametrize("trim", [False, True])
def test_no_parser_loses_a_record_of_a_random_file(p, trim, above):
    rng, text, count = random.Random(11), {}, 240
    for i in range(count):
        text[f"{i:04}"] = _random_csv(rng, above)
        for folder in (*PARSERS, "gz"):
            data = text[f"{i:04}"].encode()
            name = f"{folder}/{i:04}.csv" + (".gz" if folder == "gz" else "")
            p.file(name, gzip.compress(data) if folder == "gz" else data)
    select = "left(parse_filename(s.metadata_filename), 4) AS f, s.metadata_file_row_number AS n, "
    select += ", ".join(f"s.c{c} AS c{c}" for c in range(1, 41))
    by = {**BY_POSITION, "file_format": {**CSV, "trim_space": trim, "skip_header": 1 + above}}
    for name in (*PARSERS, "gz"):
        p.model(name, select, **by, **PARSERS.get(name, {}))
    p.run()
    clean, loaded = {}, {}
    is_key = re.compile(r"k\d+[ez]").search
    for name in (*PARSERS, "gz"):
        ledger = p.ledger(name, "event, rows_loaded, rows_rejected")
        rows: dict = {}
        for file, _, *values in p.q(f"select * from @{name} order by f, n"):
            rows.setdefault(file, []).append(values)
        assert len(ledger) == count
        for file, (event, n_loaded, n_rejected) in ((k[:4], v) for k, v in ledger.items()):
            got = rows.get(file, [])
            loaded[name, file] = got
            assert len(got) == n_loaded, (name, text[file])
            if event == "reject" or n_rejected:
                continue
            clean[name, file] = got
            have = "|".join(value for row in got for value in row if value)
            missing = set(re.findall(r"k\d+[ez]", text[file])) - set(re.findall(r"k\d+[ez]", have))
            assert not missing, (name, missing, text[file], got)
            if '"' not in text[file]:  # then a line end always ends a record
                assert "\r" not in have and "\n" not in have, (name, text[file], got)
    # The exact parser and the fast one are one parser to the user.
    for i in text:
        assert loaded["exact", i] == loaded["fast", i], text[i]
    if trim:  # then all of them agree where a field begins
        for name, i in clean:
            if ("exact", i) in clean and name != "exact":
                shape = [[bool(is_key(v or "")) for v in row] for row in clean[name, i]]
                assert shape == [
                    [bool(is_key(v or "")) for v in row] for row in clean["exact", i]
                ], text[i]
    # A file that is regular in every way is not refused by any parser.
    for i, body in text.items():
        if '"' not in body and len(set(re.findall(r"\r\n|\r|\n", body))) == 1:
            assert all((name, i) in clean for name in (*PARSERS, "gz")), body
    assert all(sum(name == key[0] for key in clean) > count / 5 for name in (*PARSERS, "gz"))

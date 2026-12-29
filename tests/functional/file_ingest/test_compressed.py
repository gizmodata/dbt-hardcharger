"""file_ingest: compressed files. What DuckDB's readers don't say about them: that a .zst file was
cut short, that the text of a .gz file isn't as long as it should be, or that an option of
file_format has no effect."""

import csv
import gzip
import io
import json
import random
import zlib

import pyarrow as pa
import pytest

from tests.functional.file_ingest.support import BY_POSITION, CSV, JAN

ESCAPE = {**CSV, "escape_unenclosed_field": "\\"}


def zst(data: bytes) -> bytes:
    return pa.compress(buf=data, codec="zstd", asbytes=True)


PACK = {"gz": gzip.compress, "zst": zst}


def rows(kind: str, count: int, first: int = 0) -> str:
    rng = random.Random(5)
    line = '{"id":%d,"name":"n%s"}\n' if kind == "json" else "%d,n%s\n"
    return "".join(line % (i, rng.random()) for i in range(first, first + count))


def model(p, kind: str, /, **config) -> None:
    if kind == "json":
        p.model("m", "s.c1 ->> '$.id' AS id", file_format={"type": "json"}, **config)
    else:
        p.model("m", "s.id AS id", file_format=CSV, **config)


# ------------------------------------------------- zstd: is all of the file there?


@pytest.mark.parametrize("kind", ["csv", "json"])
def test_a_zst_file_that_was_cut_short_is_rejected(p, kind):
    top = "id,name\n" if kind == "csv" else ""
    text = (top + rows(kind, 60000)).encode()
    whole = zst(text)
    half = text.index(b"\n", len(text) // 2) + 1
    two = zst(text[:half]) + zst(text[half:])
    cuts = {f"cut{n:07}": whole[:-n] for n in (1, 2, 3, 4, 9, 100, len(whole) // 2)}
    cuts |= {f"head{n:02}": whole[:n] for n in (4, 5, 9, 10, 12)}
    cuts |= {f"second{n:05}": two[:-n] for n in (1, 3000)}
    for name, data in cuts.items():
        p.file(f"m/{name}.{kind}.zst", data)
    p.file(f"m/whole.{kind}.zst", whole)
    p.file(f"m/two.{kind}.zst", two)
    model(p, kind)
    p.run()
    assert dict(p.rejects()) == {
        f"{name}.{kind}.zst": "the compressed file is cut short: its zstd data has no end"
        for name in cuts
    }
    assert p.q("select count(*), count(distinct id) from @m") == [(120000, 60000)]


#: The text "id,name\n1,x\n2,x\n3,x\n" (the last one: 100 times) as other programs write it.
FRAMES = {
    "checksum": "28b52ffd2414a1000069642c6e616d650a312c780a322c780a332c780af165c9b9",
    "blocks": "28b52ffd045848000069642c6e616d650a315900002c780a322c780a332c780af165c9b9",
    "window": "28b52ffd0008e50000a069642c6e616d650a312c780a322c780a332c780a010072bf7f3201",
}


def test_every_kind_of_zstd_frame_is_followed_to_its_end(p):
    frames = {name: bytes.fromhex(data) for name, data in FRAMES.items()}
    note = bytes.fromhex("502a4d18") + (5).to_bytes(length=4, byteorder="little") + b"notes"
    more = zst(b"4,x\n")
    # Blocks that repeat one byte, here a line end: many more than the size of the file suggests.
    run = bytes.fromhex("28b52ffd0058") + b"\x42\x00\x00\x0a" * 3000 + b"\x43\x00\x00\x0a"
    good = {
        **frames,
        "notes first": note + frames["blocks"],
        "notes between": frames["checksum"] + note + more,
        "notes last": frames["checksum"] + note,
        "run": frames["checksum"] + run + more,
    }
    bad = {
        "no checksum": frames["checksum"][:-4],
        "half a note": frames["checksum"] + note[:-1],
        "half the head of a note": frames["checksum"] + note[:6],
        "text after": frames["checksum"] + b"4,x\n",
        "zeros after": frames["checksum"] + bytes(100),
        "a new start": frames["checksum"] + more[:3],
        "reserved block": frames["checksum"] + bytes.fromhex("28b52ffd0058") + b"\x07\x00\x00",
        "text": b"id,name\n1,x\n",
        "gzip": gzip.compress(b"id,name\n1,x\n"),
        "short": b"id",
    }
    for name, data in {**good, **bad}.items():
        p.file(f"m/{name}.csv.zst", data)
    p.model("m", "s.metadata_filename AS f, s.id AS id", file_format=CSV)
    p.run()
    cut = "the compressed file is cut short: its zstd data has no end"
    more_bytes = "the compressed file has other bytes after the end of its zstd data"
    no_zstd = "the name of the file ends in .zst, but it is not compressed with zstd"
    assert {name[:-8]: reason for name, reason in p.rejects()} == {
        "no checksum": cut,
        "half a note": cut,
        "half the head of a note": cut,
        "text after": more_bytes,
        "zeros after": more_bytes,
        "a new start": more_bytes,
        "reserved block": "the compressed file is damaged",
        "text": no_zstd,
        "gzip": no_zstd,
        "short": no_zstd,
    }
    got = p.q("select parse_filename(f), count(*) from @m group by all")
    want = {name: 3 for name in good} | {"notes between": 4, "run": 4}
    # The header is in each repetition, and all but the first are rows here.
    assert {name[:-8]: n for name, n in got} == want | {"window": 399}
    p.model("m", "s.metadata_filename AS f, s.id AS id", file_format=CSV, on_load_error="abort")
    assert "nothing was loaded" in p.run("--full-refresh", ok=False)


@pytest.mark.parametrize("damage", ["truncated", "not zstd", "bytes after", "broken block"])
@pytest.mark.parametrize("kind", ["csv", "json"])
def test_a_damaged_zst_file_costs_only_itself(p, kind, damage):
    data = zst((("id,name\n" if kind == "csv" else "") + rows(kind, 3000)).encode())
    broken = {
        "truncated": data[:-200],
        "not zstd": rows(kind, 10).encode(),
        "bytes after": data + b"xxxx" * 5,
        "broken block": data[:40] + bytes(200) + data[240:],
    }[damage]
    for i in range(3):
        p.file(f"m/{i}.{kind}.zst", data, mtime=JAN + i)
    p.file(f"m/bad.{kind}.zst", broken, mtime=JAN + 1)
    model(p, kind)
    p.run()
    assert [name for name, _ in p.rejects()] == [f"bad.{kind}.zst"]
    assert p.q("select count(*), count(distinct id) from @m") == [(9000, 3000)]


# ------------------------------------------------- gzip: the length of the text


@pytest.mark.parametrize("kind", ["csv", "json"])
def test_a_gz_file_whose_text_has_another_length_is_rejected(p, kind):
    top = "id,name\n" if kind == "csv" else ""
    text = (top + rows(kind, 60000)).encode()
    whole = gzip.compress(text, compresslevel=6)
    flipped = {}  # one wrong bit, where that changes the length and the reader doesn't notice
    for at in range(len(whole) // 10, len(whole) - 10, 1001):
        data = bytearray(whole)
        data[at] ^= 1
        reader = zlib.decompressobj(wbits=-15)
        try:
            length = len(reader.decompress(bytes(data[10:])))
        except zlib.error:
            continue
        if reader.eof and abs(length - len(text)) > 3 and len(flipped) < 5:
            flipped[f"flip{at}.{kind}.gz"] = bytes(data)
    assert len(flipped) == 5
    lie = whole[:-4] + (len(text) - 100).to_bytes(length=4, byteorder="little")
    lies = {f"length.{kind}.gz": lie, f"part.{kind}.gz": whole + lie}
    for name, data in {**flipped, **lies, f"whole.{kind}.gz": whole}.items():
        p.file(f"m/{name}", data)
    model(p, kind)
    p.run()
    rejects = dict(p.rejects())
    assert set(rejects) == {*flipped, *lies}
    assert all("not as long" in rejects[name] for name in lies)
    assert p.q("select count(*), count(distinct id) from @m") == [(60000, 60000)]


@pytest.mark.parametrize("latin1", [False, True])
def test_the_length_of_a_good_gz_file_is_right_whatever_its_lines(p, latin1):
    """A wrong length would reject a good file."""
    text = {
        "lf": "id,name\n1,a\n",
        "crlf": "id,name\r\n1,a\r\n",
        "no end": "id,name\n1,a",
        "crlf no end": "id,name\r\n1,a",
        "breaks in values": 'id,name\r\n1,"a\nb"\r\n2,"\n\n\n\n\n"\r\n3,c\r\n4,d\r\n',
        "crlf in values": 'id,name\n1,"a\r\nb"\n2,"\r\n\r\n\r\n\r\n\r\n"\n3,c\n',
        "blank": "id,name\n\n\n1,a\n\n\n",
        "accents": "id,name\n" + "1,éüß\n2,ñ\n" * 50,
        "header only": "id,name\n",
        "nul": "id,name\n1,a\0b\n",
    }
    if not latin1:
        text |= {"bom": "\ufeffid,name\n1,a\n", "bom crlf": "\ufeffid,name\r\n1,€"}
    encoding = "latin-1" if latin1 else "utf-8"
    for name, body in text.items():
        data = body.encode(encoding=encoding)
        p.file(f"m/{name}.csv.gz", gzip.compress(data))
        cut = data.index(b"\n") + 1
        parts = [data[:cut], data[cut:], b""]  # an empty part at the end, as bgzip writes it
        p.file(f"m/{name} in parts.csv.gz", b"".join(gzip.compress(part) for part in parts))
    p.model("m", "s.id AS id", file_format={**CSV, "encoding": "iso-8859-1" if latin1 else "utf-8"})
    p.run()
    assert p.rejects() == [] and len(p.ledger("m")) == 2 * len(text)
    ones = 2 * (len(text) - 1 + 49)
    assert p.q("select count(*) from @m where id = '1'") == [(ones,)]


def test_no_good_gz_file_is_taken_for_a_damaged_one(p):
    """Random line ends, breaks in values, marks at the start and files in two parts."""
    rng = random.Random(3)
    values = ["", "x", "é€", "l\nm", "a\r\nb", "\n\n", 'q"r', ",", "\ufeff"]
    for i in range(300):
        out = io.StringIO()
        writer = csv.writer(out, lineterminator=rng.choice(["\n", "\r\n"]))
        writer.writerow(["id", "a", "b"])
        for j in range(rng.choice([0, 1, 3, 40])):
            writer.writerow([j, rng.choice(values), rng.choice(values)])
        text = rng.choice(["", "\ufeff"]) + out.getvalue()
        data = (text if rng.random() < 0.6 else text.rstrip("\r\n")).encode()
        cut = rng.choice([0, rng.randrange(len(data))])
        parts = [data[:cut], data[cut:]] if cut else [data]
        p.file(f"m/{i}.csv.gz", b"".join(gzip.compress(part) for part in parts))
    p.model("m", "s.id AS id, s.a AS a, s.b AS b", file_format=CSV)
    p.run()
    # A CR in a value of the last lines hides from the reader that a quote was closed.
    rejects = {reason for _, reason in p.rejects()}
    assert all(reason.startswith("a quote in the last record") for reason in rejects)
    assert len(p.rejects()) < 40 and len(p.ledger("m")) == 300


def test_stray_line_ends_do_not_make_a_gz_file_look_damaged(p):
    """Such files can be rejected, but the archive is whole."""
    rng = random.Random(9)
    for i in range(600):
        rows = [rng.choice(["x", '"a\nb"', '"c"', "é"]) for _ in range(rng.choice([1, 3, 20]))]
        text = "id,a\n" + "".join(f"{j},{row}\n" for j, row in enumerate(rows))
        if rng.random() < 0.5:
            text = text.replace("\n", "\r\n")
        for _ in range(rng.choice([1, 2, 3])):
            at = rng.randrange(5, len(text) + 1)
            text = text[:at] + rng.choice(["\r", "\r", "\n", "\r\n", '"']) + text[at:]
        p.file(f"m/{i}.csv.gz", gzip.compress(text.encode()))
    p.model("m", "s.c1 AS id, s.c2 AS a", file_format=CSV, match_columns="position")
    p.run()
    assert [name for name, reason in p.rejects() if "not as long" in reason] == []


def test_a_gz_file_with_text_that_is_not_utf8_keeps_its_good_rows(p):
    text = b"id,name\n1,x\n2,\xe9\n3,\xe9\xff\xff\n4,x\n"
    p.file("m/a.csv.gz", gzip.compress(text))
    p.file("m/b.csv.gz", gzip.compress(text[:13]) + gzip.compress(text[13:]))
    p.model("m", "s.id AS id, s.name AS name", file_format=CSV)
    p.run()
    assert p.ledger("m", "event, rows_loaded, rows_rejected") == {
        f"{name}.csv.gz": ("load", 2, 2) for name in "ab"
    }


# ------------------------------------------------- options and names


@pytest.mark.parametrize("skip", [0, 1])
@pytest.mark.parametrize("reader", ["gz", "zst", "large"])
@pytest.mark.parametrize("on_load_error", ["skip_row", "abort"])
def test_escape_unenclosed_field_works_in_every_file(p, reader, skip, on_load_error):
    body = (
        '1,Smith\\, John,Rome\r\n2,a\\\\b,"x\\"\r\n3,t\\tb,"l\nb"\r\n4,"a\\,b",\\N\r\n5,"x"y,\r\n'
    )
    plain = "id,name,city\n" * skip + "9,x,y\n"
    for name, text in {"a": "id,name,city\r\n" * skip + body, "plain": plain}.items():
        p.file(f"exact/{name}.csv", text)
        data = PACK[reader](text.encode()) if reader in PACK else text.encode()
        p.file(f"{reader}/{name}.csv" + (f".{reader}" if reader in PACK else ""), data)
    for name in ("exact", reader):
        p.model(
            name,
            "s.c1 AS a, s.c2 AS b, s.c3 AS c",
            file_format={**ESCAPE, "skip_header": skip},
            match_columns="position",
            on_load_error=on_load_error if name == reader else "skip_row",
            **({"exact_parser_max_mb": 0} if name == "large" else {}),
        )
    p.run(ok=on_load_error == "skip_row")
    want = p.q("select * from @exact order by a")
    assert want[0] == ("1", "Smith, John", "Rome") and ("3", "t\tb", "l\nb") in want
    if on_load_error == "abort":
        assert "malformed quoted field" in p.output
        return
    assert p.q(f"select * from @{reader} order by a") == want
    parsers = {name.split(".")[0]: row for name, row in p.ledger(reader, "parser").items()}
    assert parsers == {"a": ("exact",), "plain": ("large",)}


def test_a_file_with_escapes_that_cannot_be_rebuilt_says_why(p):
    p.file("m/a.csv.gz", gzip.compress(b"id,name\n1,x\\,z\n2,\xe9\n"))
    p.model("m", "s.id AS id, s.name AS name", file_format=ESCAPE)
    p.run()
    ((_, reason),) = p.rejects()
    assert "escape_unenclosed_field needs its whole text" in reason
    assert "but some lines of its data are not valid UTF-8" in reason


def test_escape_unenclosed_field_by_name_in_a_gz_file(p):
    text = "id,na\\,me,city\n1,Smith\\, John,Rome\n"
    p.file("m/a.csv.gz", gzip.compress(text.encode()))
    p.model("m", 's.id AS id, s."na,me" AS b, s.city AS c', file_format=ESCAPE)
    p.run()
    assert p.q("select * from @m") == [("1", "Smith, John", "Rome")]


@pytest.mark.parametrize(
    "text, skip",
    [
        ('id,"na\nme"\n1,a\n2,b\n', 1),
        ('id,"na me"\n1,a\n2,"d\ne"\n', 1),
        ('\nid,"na me"\n1,a\n2,b\n', 2),
    ],
)
def test_a_percent_sign_in_the_name_of_a_compressed_file(p, text, skip):
    names = [
        "sales%returns",
        "sales%states",
        "%s%r%i",
        "a, ignore_errors = true",
        "strict_mode = false",
    ]
    for name in names:
        p.file(f"m/{name}.csv.gz", gzip.compress(text.encode()))
    p.model("m", 's.id AS id, s."na me" AS b', file_format={**CSV, "skip_header": skip})
    p.run()
    assert p.rejects() == []
    assert p.q("select count(*), count(distinct id) from @m") == [(2 * len(names), 2)]


def test_a_percent_sign_in_a_json_path(p):
    document = json.dumps(obj={"id": 1, "%s": "x", "a%sb": "y"})
    p.file("m/a.json", document + "\n" + document + "\n")
    p.file("m/b.json.gz", gzip.compress(document.encode()))
    select = """s.c1 ->> '$."%s"' AS a, s.c1 ->> '$."a%sb"' AS b"""
    p.model("m", select, file_format={"type": "json"})
    p.run()
    assert p.q("select * from @m") == [("x", "y")] * 3


@pytest.mark.parametrize("kind", ["csv", "json"])
def test_a_compressed_file_whose_name_does_not_say_so(p, kind):
    text = (("id,name\n" if kind == "csv" else "") + rows(kind, 3000)).encode()
    said = {
        "a.GZ": (gzip.compress(text), "gzip"),
        "a.gzip": (gzip.compress(text), "gzip"),
        f"a.{kind}": (zst(text), "zstd"),
        "a.zip": (b"PK\x03\x04\x14\x00" + text, "Excel"),
        "a.Z": (b"\x1f\x9d\x90" + text, "can't read"),
        "text.gz": (text, "not compressed with gzip"),
    }
    for name, (data, _) in said.items():
        p.file(f"m/{name}", data)
    p.file(f"m/good.{kind}", text)
    model(p, kind)
    p.run()
    rejects = dict(p.rejects())
    assert set(rejects) == set(said)
    assert all(word in rejects[name] for name, (_, word) in said.items()), rejects
    assert p.q("select count(*) from @m") == [(3000,)]


@pytest.mark.parametrize("nl", ["\n", "\r\n"])
@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le", "utf-16-be", "utf-32"])
@pytest.mark.parametrize("kind", ["csv", "json"])
def test_utf16_is_refused_by_every_parser(p, kind, encoding, nl):
    text = f"id,name{nl}1,a{nl}2,b{nl}" if kind == "csv" else f'{{"id":1}}{nl}{{"id":2}}{nl}'
    data = text.encode(encoding=encoding)
    p.file(f"m/a.{kind}", data)
    p.file(f"m/b.{kind}.gz", gzip.compress(data))
    p.file(f"m/c.{kind}.zst", zst(data))
    p.file(f"m/good.{kind}", text)
    p.file(f"large/d.{kind}", data)
    by = BY_POSITION if kind == "csv" else {"file_format": {"type": "json"}}
    select = "s.c1 AS id" if kind == "csv" else "s.c1 ->> '$.id' AS id"
    p.model("m", select, **by)
    p.model("large", select, exact_parser_max_mb=0, **by)
    p.run()
    rejects = dict(p.rejects() + p.rejects("large"))
    assert set(rejects) == {f"a.{kind}", f"b.{kind}.gz", f"c.{kind}.zst", f"d.{kind}"}
    if kind == "csv":
        assert all("UTF-16" in reason for reason in rejects.values()), rejects
    assert "UTF-16" in rejects[f"a.{kind}"]
    assert p.q("select id from @m order by id") == [("1",), ("2",)]


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le", "utf-16-be"])
def test_utf16_in_a_single_line(p, encoding):
    data = "1,a".encode(encoding=encoding)
    p.file("m/a.csv", data)
    p.file("m/b.csv.gz", gzip.compress(data))
    p.file("m/good.csv", "2,b")
    p.model("m", "s.c1 AS id", file_format={**CSV, "skip_header": 0})
    p.run()
    assert p.q("select id from @m") == [("2",)]
    rejects = dict(p.rejects())
    assert set(rejects) == {"a.csv", "b.csv.gz"} and "UTF-16" in rejects["a.csv"]
    # After a mark the only line isn't UTF-8, and nothing is left to look at.
    assert ("UTF-16" in rejects["b.csv.gz"]) is (encoding != "utf-16")


def test_a_nul_in_a_value_is_not_utf16(p):
    p.file("m/a.csv", "id,name\n1,a\0\n2,\0b\n")
    p.file("m/b.csv.gz", gzip.compress(b"id,name\n1,a\0\n2,\0b\n"))
    p.model("m", "s.id AS id, s.name AS name", file_format=CSV)
    p.run()
    assert p.rejects() == [] and p.q("select count(*) from @m") == [(4,)]


def test_a_gz_file_that_is_windows_1252(p):
    p.file("m/a.csv.gz", gzip.compress(b"id,name\n1,\x80 5\n"))
    p.file("m/b.csv.gz", gzip.compress(b"id,name\n1,\xe9\n"))
    p.model("m", "s.name AS name", file_format={**CSV, "encoding": "iso-8859-1"})
    p.run()
    ((name, reason),) = p.rejects()
    assert name == "a.csv.gz" and "Windows-1252" in reason
    assert p.q("select * from @m") == [("é",)]

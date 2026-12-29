"""file_ingest: lines that look like the header, files that wait, and what the log must not leave
out."""

import gzip

import pyarrow as pa
import pytest

from tests.functional.file_ingest.support import CSV, JAN

FEED = """id first_name last_name email phone city state zip created_at updated_at status
contract_no premium term miles vin""".split()
#: The model reads 7 of the 16 columns.
SELECT = ", ".join(f"s.c{i} AS c{i}" for i in (1, 4, 12, 13, 14, 15, 16))
SOME = ["id", "email", "phone", "city", "state"]


def table(names, rows: int = 3, first: int = 0) -> str:
    lines = [",".join(f"{n}{i}" if n else "" for n in names) for i in range(first, first + rows)]
    return "\n".join([",".join(names), *lines]) + "\n"


# ------------------------------------------------- header_search


ABOVE = {
    "legend": ",".join(SOME) + "\n",
    "legend of full width": ",".join(SOME + [""] * 11) + "\n",
    "small table": table(SOME, first=50),
    "title and legend": "A report\n" + ",".join(SOME) + "\n",
}


@pytest.mark.parametrize("skip", [1, 2])
@pytest.mark.parametrize("above", ABOVE)
def test_header_search_prefers_the_line_with_half_of_the_names(p, above, skip):
    p.file("m/a.csv", ABOVE[above] + table(FEED))
    file_format = {**CSV, "skip_header": skip}
    p.model("m", SELECT, file_format=file_format, header_columns=FEED, header_search=10)
    p.run()
    want = [(f"id{i}", f"email{i}", f"contract_no{i}", f"vin{i}") for i in range(3)]
    assert p.q("select c1, c4, c12, c16 from @m order by c1") == want
    line = ABOVE[above].count("\n") + 1
    layout = "expected" if line == skip else f"expected; header in line {line}"
    assert p.ledger("m", "layout, rows_loaded") == {"a.csv": (layout, 3)}


def test_header_search_takes_the_best_of_the_lines_that_only_the_list_explains(p):
    """No line has 4 of the 7 names that the model reads."""
    more = [*FEED[:11], "vin"]
    p.file("m/better below.csv", ",".join(SOME) + "\n" + table(more))
    p.file("m/better above.csv", table(more, rows=1) + ",".join([*SOME, *[""] * 7]) + "\n")
    p.model("m", SELECT, file_format=CSV, header_columns=FEED, header_search=5)
    p.run()
    layouts = {name: row[0] for name, row in p.ledger("m", "layout").items()}
    assert layouts["better below.csv"].endswith("header in line 2")
    assert "header in line" not in layouts["better above.csv"]
    assert p.q("select c1, c16 from @m where c1 <> 'id' order by all") == [
        *[("id0", "vin0")] * 2,
        ("id1", "vin1"),
        ("id2", "vin2"),
    ]


def test_header_search_prefers_half_of_the_names_to_more_known_ones(p):
    header = ["contract_no", "premium", "term", "miles"]
    p.file("m/a.csv", "A report\n" + table(header, rows=1) + ",".join(SOME) + "\n")
    p.model("m", SELECT, file_format=CSV, header_columns=FEED, header_search=10)
    p.run()
    ((layout,),) = p.ledger("m", "layout").values()
    assert "header in line 2;" in layout
    assert p.q("select c12, c13 from @m order by 1") == [
        ("contract_no0", "premium0"),
        ("id", "email"),
    ]


READ = [FEED[i - 1] for i in (1, 4, 12, 13, 14, 15, 16)]


@pytest.mark.parametrize("title", ["", "A report\n"])
def test_header_search_rejects_a_file_with_two_possible_headers(p, title):
    """The columns that somebody needs, listed above the real header, are in other places."""
    first = 2 if title else 1
    files = {
        "listed": ",".join(READ) + "\n" + table(FEED),
        "padded": ",".join(READ + [""] * 9) + "\n" + table(FEED),
        "two tables": table(READ) + table(FEED),
        "all names, other order": ",".join(FEED[::-1]) + "\n" + table(FEED),
        "more names than the real one": ",".join(FEED) + "\n" + table(READ),
        "few names, twice": ",".join(SOME) + "\n" + table(SOME[::-1]),
    }
    for name, text in files.items():
        p.file(f"m/{name}.csv", title + text)
    good = {"fewer": table(READ), "all": table(FEED), "more": table([*FEED, "new"])}
    for name, text in good.items():
        p.file(f"m/{name}.csv", title + text)
    p.model("m", SELECT, file_format=CSV, header_columns=FEED, header_search=10)
    p.run()
    assert dict(p.rejects()) == {
        f"{name}.csv": f"line {first} and line {first + (4 if name == 'two tables' else 1)} "
        "could both be the header"
        for name in files
    }
    assert p.q("select c1, c16, count(*) from @m group by all order by 1") == [
        (f"id{i}", f"vin{i}", 3) for i in range(3)
    ]


@pytest.mark.parametrize("nl", ["\n", "\r\n"])
@pytest.mark.parametrize("title", ["", "A report\n"])
@pytest.mark.parametrize("listed", [True, False])
def test_the_lines_of_one_header_are_not_two_headers(p, listed, title, nl):
    """The text after the line break in the first name has as many known names as the whole."""
    names = ["Row\nNo", *READ]
    rows = "".join(f"{i}," + ",".join(f"{x}{i}" for x in READ) + "\n" for i in range(3))
    text = title + '"Row\nNo",' + ",".join(READ) + "\n" + rows
    p.file("m/a.csv", text.replace("\n", nl))
    p.model(
        "m",
        ", ".join(f"s.{x} AS {x}" for x in READ),
        file_format=CSV,
        header_search=10,
        **({"header_columns": [*names, "absent"]} if listed else {}),
    )
    p.run()
    assert p.rejects() == []
    assert p.q("select id, vin from @m order by 1") == [(f"id{i}", f"vin{i}") for i in range(3)]


def test_a_value_that_is_a_column_name_is_not_a_header(p):
    p.file("m/a.csv", "A report\nid,phone,note\n1,555,x\n2,Phone,Email\n")
    p.model("m", "s.phone AS phone", file_format=CSV, header_search=10)
    p.run()
    assert p.rejects() == [] and p.q("select phone from @m order by 1") == [("555",), ("Phone",)]


def test_rows_that_hold_column_names_are_not_headers(p):
    contacts = "id,email,phone,city\n1,email,phone,city\n2,,phone,\n"
    pasted = 'id,email,phone,city\n1,"see\nid,email,phone\nabove",5,x\n'
    p.file("m/contacts.csv", contacts)
    p.file("m/title.csv", "A report\n" + contacts)
    p.file("m/pasted.csv", pasted)
    p.model("m", "s.id AS id, s.email AS email", file_format=CSV, header_search=10)
    p.run()
    assert p.rejects() == []
    assert p.q("select id, count(*) from @m group by 1 order by 1") == [("1", 3), ("2", 2)]


def test_header_search_reads_only_the_files_of_its_batch(p):
    """A run through many files would else read those of all earlier batches again."""
    for i in range(3):
        p.file(f"m/{i}.csv", table(FEED, rows=1, first=i), mtime=JAN + i)
    p.model("m", SELECT, file_format=CSV, header_columns=FEED, header_search=10, batch_max_files=1)
    empty = "{%- if not n -%}{{ return({}) }}{%- endif -%}"
    p.change_macro(empty, "{{ log('looked at ' ~ n, info=True) }}" + empty)
    p.run()
    assert [x for x in p.output.splitlines() if x.startswith("looked at")] == ["looked at 1"] * 3
    assert p.q("select c1 from @m order by 1") == [("id0",), ("id1",), ("id2",)]


def test_header_search_warns_of_a_small_table_above_the_header(p):
    p.file("m/table.csv", "id,email\n1,x\n2,y\n" + table(FEED))
    p.file("m/title.csv", "A report,by me\nof 2026\n" + table(FEED))
    p.model("m", SELECT, file_format=CSV, header_columns=FEED, header_search=10)
    p.run()
    warnings = [x for x in p.output.splitlines() if "rows of a small table" in x]
    assert len(warnings) == 1 and "table.csv, have 2 line(s) above the header" in warnings[0]
    assert p.q("select count(*) from @m") == [(6,)]


def test_a_compressed_file_needs_half_of_the_names_with_header_search(p):
    """It isn't searched, so nobody would notice the real header further down."""
    p.file("m/a.csv.gz", gzip.compress((ABOVE["legend"] + table(FEED)).encode()))
    p.file("m/b.csv.gz", gzip.compress(table(FEED).encode()))
    p.model("m", SELECT, file_format=CSV, header_columns=FEED, header_search=10)
    p.run()
    reason = "unrecognised header: it has 2 of 7 expected names"
    assert p.rejects() == [("a.csv.gz", reason)] and p.q("select count(*) from @m") == [(3,)]


# ------------------------------------------------- compressed files


@pytest.mark.parametrize("nl", ["\n", "\r\n", "\r\n\r\n", "\r\r"])
@pytest.mark.parametrize("end", [True, False])
def test_a_gz_file_with_rows_that_are_not_utf8_loses_only_those(p, nl, end):
    rows = [f"{i},name {i}" for i in range(5)]
    bad = {"first": [0], "middle": [2], "last": [4], "two": [1, 2], "ends": [0, 4]}
    for name, places in bad.items():
        text = [f"{i},Ren\xe9" if i in places else row for i, row in enumerate(rows)]
        data = nl.join(["id,name", *text]) + nl * end
        p.file(f"m/{name}.csv.gz", gzip.compress(data.encode(encoding="latin-1")))
    long = nl.join(["id,name", f"0,{'x' * 20000}\xe9", *rows[1:]]) + nl * end
    p.file("m/long.csv.gz", gzip.compress(long.encode(encoding="latin-1")))
    p.model("m", "s.id AS id, s.name AS name", file_format=CSV)
    p.run()
    assert p.ledger("m", "event, rows_loaded, rows_rejected") == {
        f"{name}.csv.gz": ("load", 5 - len(places), len(places))
        for name, places in {**bad, "long": [0]}.items()
    }


@pytest.mark.parametrize("encoding", ["utf-8", "latin-1"])
@pytest.mark.parametrize("nl", ["\n", "\r\n"])
def test_a_changed_length_is_noticed_beside_lines_that_are_not_utf8(p, nl, encoding):
    rows = [f"{i},name {i}" for i in range(50)]
    text = nl.join(["id,name", f"0,{'x' * 100}\xe9\xff", *rows[1:]]) + nl
    data = gzip.compress(text.encode(encoding="latin-1"))
    p.file("m/good.csv.gz", data)
    for change in (-3, 5):  # as if the reader had lost some of the text, or made some up
        length = (len(text) + change).to_bytes(length=4, byteorder="little")
        p.file(f"m/bad{change}.csv.gz", data[:-4] + length)
    p.model("m", "s.id AS id, s.name AS name", file_format={**CSV, "encoding": encoding})
    p.run()
    ledger = p.ledger("m", "event, rows_loaded")
    assert ledger.pop("good.csv.gz") == ("load", 49 if encoding == "utf-8" else 50)
    assert [row[0] for row in ledger.values()] == ["reject", "reject"]


def test_large_compressed_files_are_read_without_the_check(p):
    """The check needs the file as one value, which the server can't make of one over 4 GB."""
    good = "id,name\n" + "".join(f"{i},n{i * 7919 % 100003}\n" for i in range(60000))
    packed = pa.compress(buf=good.encode(), codec="zstd", asbytes=True)
    p.file("m/cut.csv.zst", packed[:-3])
    p.file("m/whole.csv.zst", packed)
    p.file("m/whole.csv.gz", gzip.compress(good.encode()))
    p.file("m/small.csv.zst", pa.compress(buf=b"id,name\n1,x\n", codec="zstd", asbytes=True)[:-3])
    p.model("m", "s.id AS id", file_format=CSV)
    p.change_macro("return(1000000000)", "return(100000)")
    p.run()
    said = [x for x in p.output.splitlines() if "without checking that they are complete" in x]
    assert len(said) == 1 and "3 compressed file(s) over 0 MB, for example" in said[0]
    assert [name for name, _ in p.rejects()] == ["small.csv.zst"]
    assert p.q("select count(*) >= 120000 from @m") == [(True,)]


@pytest.mark.parametrize("kind", ["csv", "json"])
def test_a_gz_file_damaged_near_its_start_costs_only_itself(p, kind):
    line = '{"id":%d}\n' if kind == "json" else "%d\n"
    text = ("" if kind == "json" else "id\n") + "".join(line % i for i in range(2000))
    data = gzip.compress(text.encode())
    for at in range(10, 21):
        broken = bytearray(data)
        broken[at] ^= 16
        p.file(f"m/bad{at}.{kind}.gz", bytes(broken))
    p.file(f"m/good.{kind}.gz", data)
    if kind == "json":
        p.model("m", "s.c1 ->> '$.id' AS id", file_format={"type": "json"})
    else:
        p.model("m", "s.id AS id", file_format=CSV)
    p.run()
    assert p.ledger("m", "event")[f"good.{kind}.gz"] == ("load",)
    assert len(p.rejects()) >= 9 and p.q("select count(distinct id) from @m") == [(2000,)]


#: What the readers of the server say of a file that they can't unpack.
UNPACK_ERRORS = [
    "Failed to decode gzip stream: data error",
    "Unexpected end of GZIP stream: /a.gz",
    "Input is not a GZIP stream",
    "Unsupported GZIP archive: /a.gz",
    "Unsupported GZIP compression method: /a.gz",
    "Data corruption detected",
    "Unknown frame descriptor",
    "Destination buffer is too small",
    "Frame requires too much memory for decoding",
    "Dictionary mismatch",
    "Dictionary is corrupted",
    "Unsupported frame parameter",
    "Src size is incorrect",
    "Restored data doesn't match checksum",
]


def test_only_what_is_said_of_a_file_rejects_it():
    from dbt.adapters.hardcharger.impl import HardchargerAdapter

    unreadable = HardchargerAdapter.UNREADABLE_FILE
    assert all(unreadable.search(f"ExecuteQuery: IO Error: {text}") for text in UNPACK_ERRORS)
    storage = "HTTP Error: Unable to connect to URL https://b/gzip stream/a.csv.gz: 503"
    assert not unreadable.search(storage)


def test_a_sound_gz_file_that_the_server_cannot_read_is_not_called_damaged(p):
    data = gzip.compress(b"id\n1\n")
    p.file("m/checksum.csv.gz", data[:3] + b"\2" + data[4:10] + b"\0\0" + data[10:])
    p.file("m/zeros.csv.gz", data + bytes(512))
    p.model("m", "s.id AS id", file_format=CSV)
    p.run()
    reasons = [reason for _, reason in p.rejects()]
    assert len(reasons) == 2
    assert all("can't unpack" in x and "or written in a way that" in x for x in reasons)


# ------------------------------------------------- the log


def test_the_log_names_every_missing_column(p):
    names = [f"n{i}" for i in range(12)]
    for i in range(9):
        header = names + [f"x{i}"] * (0 < i < 6)
        header = [n for n in header if n not in {7: ["n2"], 8: ["n2", "n3"]}.get(i, [])]
        p.file(f"m/{i}.csv", table(header, rows=1), mtime=JAN + i)
    p.model("m", "s.c3, s.c4, s.c5", file_format=CSV, header_columns=names, batch_max_files=1)
    p.run()
    assert len([x for x in p.output.splitlines() if x.startswith("m: WARNING: header of")]) == 5
    (said,) = [x for x in p.output.splitlines() if "more header layout(s)" in x]
    assert "2 more header layout(s) in 2 file(s)" in said
    assert said.endswith("Columns that some of them lack, which are NULL: n2, n3")


def test_the_log_says_how_many_files_were_loaded_again(p):
    for i in range(3):
        p.file(f"m/{i}.csv", "id,name\n1,old\n", mtime=JAN + i)
    p.model("m", "s.id AS id, s.name AS name", file_format=CSV, batch_max_files=1)
    p.run()
    p.file("m/new.csv", "id,name\n2,x\n", mtime=JAN + 50)
    p.run()
    assert "loaded again" not in p.output
    for i in range(2):
        p.file(f"m/{i}.csv", "id,name\n1,new\n", mtime=JAN + 99 + i)
    p.file("m/2.csv", "other,header\n1,new\n", mtime=JAN + 99)  # rejected: not loaded
    p.run()
    said = [x for x in p.output.splitlines() if "loaded again" in x]
    assert len(said) == 1 and said[0].startswith("m: 2 file(s) loaded again, for example ")
    assert p.q("select name, count(*) from @m group by 1 order by 1") == [
        ("new", 2),
        ("old", 3),
        ("x", 1),
    ]
    p.run()
    assert "loaded again" not in p.output
    p.run("--full-refresh")
    assert "loaded again" not in p.output


# ------------------------------------------------- max_batches


def test_rejected_files_take_turns(p):
    """Two files stay bad. Three others were rejected only because of the model."""
    for i in range(2):
        p.file(f"m/bad{i}.csv", "other,stuff\n1,2\n", mtime=JAN + i)
    for i in range(3):
        p.file(f"m/late{i}.csv", f"key,label\n{i},x\n", mtime=JAN + 10 + i)
    p.model("m", "s.id AS id, s.name AS name", file_format=CSV)
    p.run()
    assert len(p.rejects()) == 5
    turns = {"file_format": CSV, "batch_max_files": 2, "max_batches": 1}
    p.model("m", 's."key" AS id, s.label AS name', **turns)
    loaded = []
    for _ in range(4):
        p.run()
        loaded.append(p.q("select count(*) from @m")[0][0])
    assert loaded == [0, 2, 3, 3]
    p.file("m/new.csv", "key,label\n9,x\n", mtime=JAN + 99)  # new files still come first
    p.run()
    assert p.q("select count(*) from @m") == [(4,)]

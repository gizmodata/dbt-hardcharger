"""file_ingest: with header_columns, a header is also this feed's if the file's own names say so,
and what the log says about a feed with many layouts."""

import gzip

import pytest

from tests.functional.file_ingest.support import CSV, JAN, PARSERS

FEED = [f"col {i}" for i in range(1, 90)]
#: The model reads 29 of the 89 columns.
READ = [1, *range(60, 88)]
SELECT = ", ".join(f"s.c{i} AS c{i}" for i in READ)


def line(names, value="v") -> str:
    return ",".join(names) + "\n" + ",".join(f"{value}{n.split()[-1]}" for n in names) + "\n"


def load(p, files: dict, /, select=SELECT, **config) -> dict:
    for i, (name, text) in enumerate(files.items()):
        p.file(
            f"m/{name}",
            gzip.compress(text.encode()) if name.endswith("gz") else text,
            mtime=JAN + i,
        )
    p.model("m", select, **{"file_format": CSV, "header_columns": FEED, **config})
    p.run()
    return p.ledger("m", "event, rows_loaded, layout, first_error")


@pytest.mark.parametrize("reader", [*PARSERS, "gz"])
def test_a_file_with_few_of_the_columns_that_are_read(p, reader):
    """31 names, all of the feed, but only 11 of the 29 that the model reads."""
    names = [*FEED[1:21], *FEED[59:70]]
    name = "a.csv.gz" if reader == "gz" else "a.csv"
    ledger = load(p, {name: line(names), "full.csv": line(FEED)}, **PARSERS.get(reader, {}))
    event, loaded, layout, _ = ledger[name]
    assert (event, loaded) == ("load", 1)
    absent = [f"col {i}" for i in READ if f"col {i}" not in names]
    assert layout == f"31 columns; missing: {', '.join(absent)}" and len(absent) == 18
    assert f"{layout}. Missing columns are NULL" in p.output
    got = p.q("select c1, c60, c70, c71, c87 from @m order by c1 nulls first")
    assert got == [(None, "v60", "v70", None, None), ("v1", "v60", "v70", "v71", "v87")]


REFUSED = {
    "data": "1,2026-01-01,x,,5,6,7,8\n9,2026-01-02,y,,5,6,7,8\n",
    "other feed": "key,label,sum,vat,net,gross\n1,2,3,4,5,6\n",
    "one": line(FEED[59:60]),
    "two": line(FEED[59:61]),
    "four": line(FEED[59:63]),
    "none that is read": line(FEED[1:21]),
    "half known": line([*FEED[59:67], *[f"new {i}" for i in range(8)]]),
    "one of nine unknown": line([*FEED[59:67], "new 1"]),
    "copies": line(["col 60"] * 6 + ["x 1", "x 2", "x 3"]),
}


@pytest.mark.parametrize("search", [0, 3])
def test_a_header_that_is_not_certainly_of_this_feed_is_refused(p, search):
    ledger = load(p, {f"{k}.csv": v for k, v in REFUSED.items()}, header_search=search)
    assert set(dict(p.rejects())) == {f"{k}.csv" for k in REFUSED}, ledger
    assert all(row[3].startswith("unrecognised header") for row in ledger.values())


def test_nearly_all_names_known_is_enough_and_ignored_names_are_known(p):
    names = FEED[20:70]
    files = {
        "one in ten.csv": line([*names, *[f"new {i}" for i in range(5)]]),
        "more.csv": line([*names, *[f"new {i}" for i in range(6)]]),
        "ignored.csv": line([*names, *[f"old {i}" for i in range(20)]]),
        "aliases.csv": line(names).replace("col 2", "column 2"),
    }
    listed = [[n, n.replace("col", "column")] for n in FEED]
    ignore = [f"old {i}" for i in range(20)]
    ledger = load(p, files, header_columns=listed, header_ignore=ignore)
    assert {k: v[0] for k, v in ledger.items()} == {
        "one in ten.csv": "reject",
        "more.csv": "reject",
        "ignored.csv": "load",
        "aliases.csv": "load",
    }
    # The unknown names of the first one are where missing columns should be: maybe renamed.
    assert "in its place" in ledger["one in ten.csv"][3]
    assert ledger["more.csv"][3].startswith("unrecognised header")


def test_header_search_finds_such_a_header(p):
    names = [*FEED[1:21], *FEED[59:70]]
    ledger = load(p, {"a.csv": "A report\n\n" + line(names)}, header_search=5)
    assert ledger["a.csv"][:2] == ("load", 1) and ledger["a.csv"][2].endswith("header in line 3")


def test_without_header_columns_half_of_the_names_are_needed(p):
    select = ", ".join(f's."{n}" AS "{n}"' for n in FEED[:20])
    ledger = load(p, {"a.csv": line(FEED[:9])}, select=select, header_columns=None)
    assert ledger["a.csv"][3] == "unrecognised header: it has 9 of 20 expected names"


# ------------------------------------------------- the log


def test_the_log_describes_only_the_first_layouts(p):
    names = [f"n{i}" for i in range(20)]
    files = {}
    for i in range(12):  # 12 layouts in 13 files, 3 batches; 2 of them with a column that is new
        header = [n for n in names if n != f"n{i + 1}"] + ([f"extra{i}"] if i >= 10 else [])
        files[f"{i:02}.csv"] = ",".join(header) + "\n" + ",".join("x" * len(header)) + "\n"
    files["12.csv"] = files["11.csv"]
    select = ", ".join(f"s.c{i}" for i in range(1, 21))
    ledger = load(p, files, select=select, header_columns=names, batch_max_files=5)
    assert all(row[0] == "load" for row in ledger.values())
    said = [x for x in p.output.splitlines() if x.startswith("m: ") and "header" in x]
    assert len(said) == 6, said
    assert said[-1].startswith("m: WARNING: 7 more header layout(s) in 8 file(s)")
    assert "extra11, extra10" in said[-1] and "file_ingest_ledger" in said[-1]
    assert ledger["12.csv"][2] == "20 columns; missing: n12; extra: extra11"
    p.file("m/13.csv", files["03.csv"], mtime=JAN + 99)
    p.run()
    assert "more header layout" not in p.output


def test_the_log_gives_only_the_most_frequent_reasons(p):
    files = {"many1.csv": "id,name,x\n1,2,3\n", "many2.csv": "id,name,x\n1,2,3\n"}
    files |= {f"{i}.csv": f"id,name,other{i}\n1,2,3\n" for i in range(8)}
    load(p, files, select='s.id AS id, s.name AS name, s.city AS "city"', header_columns=None)
    said = [x for x in p.output.splitlines() if "not loaded" in x]
    assert len(p.rejects()) == 10 and len(said) == 6
    assert said[0].startswith("m: WARNING: 2 file(s)") and "'x'" in said[0]
    assert said[5].startswith("m: WARNING: 4 more file(s)") and "4 other reason(s)" in said[5]

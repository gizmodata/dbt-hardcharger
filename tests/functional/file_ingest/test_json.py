"""file_ingest: JSON files."""

from tests.functional.file_ingest.support import JAN


def test_json(p):
    p.file(
        "m/lines.json",
        '{"id": 1, "n": null, "o": {"k": "v"}}\n\n{"id": "x"}\n{"id": 3, broken\n{"id": 4}\n',
        mtime=JAN,
    )
    p.file("m/array.json", '[{"id": 7}, {"id": 8}]', mtime=JAN)
    p.file("m/pretty.json", '{\n  "id": 5\n}\n', mtime=JAN)
    p.file("m/two_pretty.json", '{\n  "id": 5\n}\n{\n  "id": 6\n}\n', mtime=JAN)
    p.model(
        "m",
        "right(s.metadata_filename, 11) AS f, s.metadata_file_row_number AS n, s.c1 AS doc, "
        "CAST(s.c1 ->> '$.id' AS BIGINT) AS id, s.c1 ->> '$.o.k' AS k, CAST(s.c1 -> '$.n' AS "
        "BIGINT) AS nn",
        file_format={"type": "json", "null_if": ""},
    )
    p.run()
    assert p.q("select f, n, id, k, nn, json_type(doc::json) from @m order by all") == [
        ("/array.json", 1, None, None, None, "ARRAY"),
        ("/lines.json", 1, 1, "v", None, "OBJECT"),
        ("/lines.json", 4, 4, None, None, "OBJECT"),
        ("pretty.json", 1, 5, None, None, "OBJECT"),
        ("pretty.json", 1, 5, None, None, "OBJECT"),
        ("pretty.json", 2, 6, None, None, "OBJECT"),
    ]
    assert p.ledger("m") == {
        "lines.json": (2, 2, "row 2: column id"),
        "array.json": (1, 0, None),
        "pretty.json": (1, 0, None),
        "two_pretty.json": (2, 0, None),
    }


def test_json_null_if_acts_on_the_text_columns_of_the_result(p):
    """As in Snowflake: the document keeps its empty strings, the columns taken from it don't."""
    p.file(
        "m/a.json",
        '{"a": "", "o": {"b": ""}, "l": [""], "n": 1}\n{"a": "x", "o": {"b": "-"}, "l": '
        '["y"], "n": 2}\n{"a": " ", "n": ""}\n',
    )
    cols = (
        "s.c1 AS doc, s.c1 ->> '$.a' AS a, CAST(s.c1 ->> '$.o.b' AS VARCHAR) AS b, s.c1 "
        "->> '$.l[0]' AS l, upper(s.c1 ->> '$.a') AS u, CAST(s.c1 ->> '$.n' AS BIGINT) AS n"
    )
    p.model("m", cols, file_format={"type": "json", "null_if": ["", "-"]})
    p.run()
    assert p.q(
        "select a, b, l, u, n, doc::json ->> '$.a', doc::json ->> '$.o.b', doc::json ->> "
        "'$.l[0]' from @m order by n"
    ) == [(None, None, None, None, 1, "", "", ""), ("x", None, "y", "X", 2, "x", "-", "y")]
    assert p.ledger("m") == {"a.json": (2, 1, "row 3: column n")}
    p.model("m", cols, file_format={"type": "json"})
    p.run("--full-refresh")
    assert p.q("select a, b, l, u, n from @m order by n") == [
        ("", "", "", "", 1),
        ("x", "-", "y", "X", 2),
    ]


def test_json_documents_that_span_lines_after_single_line_ones(p):
    """Every whole document is loaded, and one broken line costs only itself."""
    p.file(
        "m/mixed.json",
        '{"a": 1}\n{\n  "a": 2,\n  "l": [\n    1,\n    2\n  ]\n}\n\n{"a": 3}\n[\n  {"a": 9}\n'
        ']\n{"a": 4}\n',
    )
    p.file(
        "m/broken.json",
        '{"a": 5}\nnot json\nnor this\n{"a": 6\n{"a": 7}\n{\n  "a": 8\n}\n  oops\n{"a": 10}\n',
    )
    p.model(
        "m",
        "s.metadata_filename AS f, s.metadata_file_row_number AS n, CAST(s.c1 ->> '$.a' AS "
        "BIGINT) AS a",
        file_format={"type": "json"},
    )
    p.run()
    assert p.q("select n, a from @m where contains(f, 'mixed') order by n") == [
        (1, 1),
        (2, 2),
        (3, 3),
        (4, None),
        (5, 4),
    ]
    assert p.q("select n, a from @m where contains(f, 'broken') order by n") == [
        (1, 5),
        (5, 7),
        (6, 8),
        (8, 10),
    ]
    assert p.ledger("m") == {
        "mixed.json": (5, 0, None),
        "broken.json": (4, 4, "row 2: invalid JSON"),
    }

"""What the file_ingest tests share."""

CSV = {"type": "csv", "delimiter": ",", "skip_header": 1, "quote": '"', "null_if": ""}
#: For the tests that are not about finding columns: c1 is the first field, whatever the header
#: says.
BY_POSITION = {"file_format": CSV, "match_columns": "position"}
#: The settings that send small files to each CSV parser.
PARSERS = {
    "exact": {"fast_parser_min_kb": 100},
    "fast": {"fast_parser_min_kb": 0},
    "large": {"exact_parser_max_mb": 0},
}
ALL3 = (
    "s.metadata_filename AS file_name, s.metadata_file_row_number AS n, "
    "s.c1 AS a, s.c2 AS b, s.c3 AS c"
)
JAN = 1767225600  # 2026-01-01 00:00:00 UTC


def abc(p, /, *, model="m", order="file_name, n"):
    return p.q(f"select n, a, b, c from @{model} order by {order}")

"""file_ingest from S3 (the suite's S3 gateway), and the examples of README.md and
docs/file-ingest.md, which read s3://my-bucket."""

from __future__ import annotations

import gzip
import re
import uuid
from pathlib import Path

import pytest

from tests.conftest import (
    DATABASE,
    S3_ACCESS_KEY,
    S3_BUCKET,
    S3_ENDPOINT,
    S3_SECRET_KEY,
)
from tests.functional.file_ingest.conftest import Project
from tests.functional.file_ingest.support import CSV, PARSERS

ROOT = Path(__file__).resolve().parents[3]
BLOCK = re.compile(
    pattern=r"<!-- test: (?P<kind>model|project|query|settings)(?: (?P<name>\w+))? -->\n"
    r"```\w+\n(?P<body>.*?)```",
    flags=re.DOTALL,
)


@pytest.fixture(scope="module")
def s3_server(hardcharger_server, s3_client):
    """The test server, with a secret for the gateway."""
    with hardcharger_server.connect(autocommit=True) as conn, conn.cursor() as cursor:
        cursor.execute(operation="INSTALL httpfs")
        cursor.execute(operation="LOAD httpfs")
        cursor.execute(
            operation="CREATE OR REPLACE SECRET file_ingest_test (TYPE S3, KEY_ID "
            f"'{S3_ACCESS_KEY}', "
            f"SECRET '{S3_SECRET_KEY}', ENDPOINT '{S3_ENDPOINT}', REGION 'us-east-1', "
            "URL_STYLE 'path', USE_SSL false)"
        )
    yield hardcharger_server
    with hardcharger_server.connect(autocommit=True) as conn, conn.cursor() as cursor:
        cursor.execute(operation="DROP SECRET IF EXISTS file_ingest_test")


@pytest.fixture(params=["native", "lake"])
def s3(request, s3_server, lake, tmp_path):
    project = Project(
        server=s3_server,
        directory=tmp_path,
        catalog=DATABASE if request.param == "native" else lake,
        location=f"s3://{S3_BUCKET}/fi-{uuid.uuid4().hex[:8]}",
    )
    yield project
    project.close()


def put(s3_client, project: Project, name: str, content: str | bytes) -> str:
    bucket, prefix = project.location.removeprefix("s3://").split("/", 1)
    body = content if isinstance(content, bytes) else content.encode()
    s3_client.put_object(Bucket=bucket, Key=f"{prefix}/{name}", Body=body)
    return f"{prefix}/{name}"


@pytest.mark.parametrize("parser", ["exact", "fast", "large"])
def test_s3_files_load_once_by_name(s3, s3_client, parser):
    first = put(s3_client, s3, "m/2026/a.csv", "Order ID,City\n1,rome\n2,oslo\n")
    put(s3_client, s3, "m/2026/b.csv", "new,City,Order ID\nx,bern,3\n")
    put(s3_client, s3, "m/2026/c.csv.gz", gzip.compress(data=b"City,Order ID\nparis,4\n"))
    put(s3_client, s3, "m/2026/d.csv", "Order ID,Town\n5,lima\n")
    put(s3_client, s3, "m/2026/readme.txt", "Order ID,City\n9,no\n")
    s3.model(
        "m",
        's.metadata_filename AS f, CAST(s."Order ID" AS BIGINT) AS id, s.city AS city, '
        "s.metadata_file_last_modified AS changed",
        file_format=CSV,
        file_pattern="2026/.*[.]csv([.]gz)?",
        fast_parser_min_kb=100 if parser == "exact" else 0,
        exact_parser_max_mb=0 if parser == "large" else 64,
    )
    s3.run()
    rows = [(1, "rome"), (2, "oslo"), (3, "bern"), (4, "paris")]
    assert s3.q("select id, city from @m order by id") == rows
    assert s3.q("select f from @m where id = 1") == [(first,)]  # the key, without the bucket
    # The time that S3 reports, in UTC.
    head = s3_client.head_object(Bucket=S3_BUCKET, Key=first)
    changed = s3.q("select changed from @m where id = 1")[0][0]
    assert changed == head["LastModified"].replace(tzinfo=None)
    assert s3.ledger("m", "parser")["a.csv"] == (parser,)
    assert s3.rejects() == [
        (
            "d.csv",
            "header lacks 'city'. If it was renamed, add the new name to header_aliases; it could "
            "be 'town'. If these files never had it, list the header in header_columns, and it is "
            "read as NULL",
        )
    ]
    s3.run()
    assert s3.q("select count(*) from @m") == [(4,)]
    # A new file and a replaced one.
    put(s3_client, s3, "m/2026/e.csv", "City,Order ID\nkyiv,6\n")
    put(s3_client, s3, "m/2026/b.csv", "City,Order ID,new,more\nberlin,33,x,y\n")
    s3.run()
    assert s3.q("select id, city from @m order by id") == rows + [(6, "kyiv"), (33, "berlin")]


@pytest.mark.parametrize("parser", [*PARSERS, "json"])
def test_s3_names_that_look_like_patterns(s3, s3_client, parser):
    """As patterns, these match data1 too, and [1] doesn't match itself. S3 has no way to open a
    name with a backslash."""
    names = ["data[1].x", "data?.x", "d*.x", "[*]?].x", "{x}.x", "data1.x", "back\\slash.x"]
    text = '{"id": %d}\n' if parser == "json" else "id\n%d\n"
    for i, name in enumerate(names):
        put(s3_client, s3, f"m/{name}", text % i)
    if parser == "json":
        s3.model("m", "CAST(s.c1 ->> '$.id' AS INT) AS id", file_format={"type": "json"})
    else:
        s3.model("m", "CAST(s.id AS INT) AS id", file_format=CSV, **PARSERS[parser])
    s3.run()
    assert s3.q("select list(id order by id) from @m") == [([0, 1, 2, 3, 4, 5],)]
    loaded = s3.ledger("m", "event, rows_loaded")
    assert loaded.pop("back\\slash.x") == ("reject", 0)
    assert loaded == {name: ("load", 1) for name in names[:-1]}
    reason = "the name of the file has a backslash"
    assert reason in s3.output and reason in s3.rejects()[0][1]
    s3.model("m", "s.metadata_filename AS f", file_format=CSV, on_load_error="abort")
    if parser != "json":
        assert reason in s3.run(ok=False)


def test_s3_json(s3, s3_client):
    put(s3_client, s3, "m/a.json", '{"id": 1, "city": "rome"}\n{"id": "x"}\n')
    s3.model("m", "CAST(s.c1 ->> '$.id' AS INT) AS id", file_format={"type": "json"})
    s3.run()
    assert s3.q("select id from @m") == [(1,)]
    assert s3.ledger("m") == {"a.json": (1, 1, "row 2: column id")}


# ------------------------------------------------- the documentation's examples

#: What the examples find in s3://my-bucket.
FILES = {
    "orders/orders_20260101.csv": 'Order ID,Status,Note\n1, open ,"a, b"\nx,open,\n',
    "orders/2026/orders_20260102.csv": "Note,Status,Order ID\n,closed,2\n",
    "customers/a.csv": 'Customer ID,Name,ZIP,City\n1,"Ann, B",00100,Rome\n',
    "customers/b.csv": "internal_note,Customer ID,Name,Post Code,City\nx,2,Ben,0150,Oslo\n",
    "reports/a.csv": "Monthly report\n\nid,name,zip,city\n1,Ann,00100,Rome\n",
    "reports/b.csv": "2,Ben,0150,Oslo\n",
    "deliveries/a.tsv": 'id\t"order to delivery\n working days"\t\n1\t4\t\n',
    "deliveries/b.tsv": '"order to\r\n\r\ndelivery\r\nworking days"\tid\t\r\n5\t2\t\r\n',
    "invoices/a.csv": "id,total,total date,tax,tax date,total,total date\n"
    "1,5.00,d1,1.00,d2,5.00,d1\n2,5.00,d1,1.00,d2,6.00,d1\n",
    "invoices/b.csv": "id,total,total date,tax,tax date\n3,7.00,d1,1.00,d2\n",
    "merged/a.csv": "id,name,zip,city\n1,Ann,00100,Rome\n2,Ben,North,0150,Oslo\n3,x\n",
}


def examples(document: str) -> list[tuple[str, str | None, str]]:
    text = (ROOT / document).read_text()
    found = [(m["kind"], m["name"], m["body"]) for m in BLOCK.finditer(string=text)]
    assert len(found) == text.count("<!-- test: ") - sum(
        text.count(f"<!-- test: {kind}")
        for kind in ("file", "server", "shell", "output", "profile", "install")
    )
    return found


@pytest.fixture
def example_project(s3_server, s3_client, tmp_path):
    bucket = "my-bucket"
    try:
        s3_client.create_bucket(Bucket=bucket)
    except s3_client.exceptions.BucketAlreadyOwnedByYou:
        pass
    for name, text in FILES.items():
        s3_client.put_object(Bucket=bucket, Key=name, Body=text.encode())
    project = Project(server=s3_server, directory=tmp_path, catalog=DATABASE)
    yield project
    project.close()


def use_examples(project: Project, document: str) -> list[tuple[str, str | None, str]]:
    found = examples(document=document)
    hooks = [body for kind, _, body in found if kind == "project"]
    assert len(hooks) == 1 and hooks[0].startswith("on-run-start:\n  - ")
    project.settings(on_run_start=[hooks[0].split("- ", 1)[1].strip().strip('"')])
    for kind, name, body in found:
        if kind == "model":
            (project.dir / "models" / f"{name}.sql").write_text(data=body)
    return found


def test_the_example_in_the_readme(example_project):
    use_examples(project=example_project, document="README.md")
    example_project.run()
    assert example_project.q("select order_id, trim(status) from @loaded_orders order by 1") == [
        (1, "open"),
        (2, "closed"),
    ]


def test_the_examples_in_the_documentation(example_project, s3_client):
    p = example_project
    found = use_examples(project=p, document="docs/file-ingest.md")
    assert [name for kind, name, _ in found if kind == "model"] == [
        "orders",
        "orders_current",
        "deliveries",
        "customers",
        "customers_listed",
        "reports",
        "invoices",
        "merged",
    ]
    p.run()
    assert p.q("select order_id, status, file_row_number from @orders order by 1") == [
        (1, "open", 1),
        (2, "closed", 1),
    ]
    assert p.q("select id, days_to_delivery from @deliveries order by 1") == [(1, "4"), (2, "5")]
    assert p.q("select customer_id, zip from @customers order by 1") == [(1, "00100"), (2, "0150")]
    assert p.q("select customer_id, zip, city from @customers_listed order by 1") == [
        (1, "00100", "Rome"),
        (2, "0150", "Oslo"),
    ]
    assert p.q("select id, city from @reports order by 1") == [(1, "Rome"), (2, "Oslo")]
    assert p.q("select id, total from @invoices order by 1") == [(1, 5), (3, 7)]
    assert p.q("select id, city from @merged order by 1") == [(1, "Rome"), (2, "Oslo")]

    # A file that is replaced: both versions are in the table, and the statements choose.
    newer = b"Order ID,Status,Note\n1,shipped,\n"
    s3_client.put_object(Bucket="my-bucket", Key="orders/orders_20260101.csv", Body=newer)
    p.run("--select", "orders")
    assert "1 file(s) loaded again, for example orders/orders_20260101.csv" in p.output
    assert p.q("select status from @orders where order_id = 1 order by 1") == [
        ("open",),
        ("shipped",),
    ]
    current = [(1, "shipped"), (2, "closed")]
    assert p.q("select order_id, status from @orders_current order by 1") == current
    (qualify,) = re.findall(
        pattern=r"`(QUALIFY file_last_modified = .*?)`",
        string=(ROOT / "docs/file-ingest.md").read_text(),
    )
    assert p.q(f"from (select order_id, status from @orders {qualify}) order by 1") == current

    queries = [body for kind, _, body in found if kind == "query"]
    assert len(queries) == 2
    layouts, rejected = (
        p.q(
            query.replace("FROM file_ingest_ledger", "FROM @file_ingest_ledger").replace(
                "my_schema.my_model", f"{p.schema}.customers_listed"
            )
        )
        for query in queries
    )
    assert sorted((row[0], row[1]) for row in layouts) == [
        ("5 columns; renamed: zip as post code", 1),
        ("expected", 1),
    ]
    assert sorted((row[0].split(".")[1], row[4]) for row in rejected) == [
        (
            "invoices",
            "row 2: the file has the column 'total' more than once, with different values",
        ),
        ("merged", "row 3: the row has 2 fields, the header 4"),
        ("orders", "row 2: column order_id"),
    ]

    # The commands for operating it, on one of the models.
    text = (ROOT / "docs/file-ingest.md").read_text()
    for command in (
        "dbt run --full-refresh --select my_model",
        "dbt run-operation file_ingest_seed --args '{models: [my_model]}'",
    ):
        assert f"`{command}`" in text
    p.dbt("run", "--full-refresh", "--select", "orders")
    p.dbt("run-operation", "file_ingest_seed", "--args", "{models: [orders]}")
    assert "already has a ledger, skipped" in p.output

    settings = [body for kind, _, body in found if kind == "settings"]
    assert len(settings) == 1
    names = re.findall(pattern=r"SET GLOBAL (\w+)", string=settings[0])
    current = "select " + ", ".join(f"current_setting('{name}')::bigint" for name in names)
    before = p.q(current)
    try:
        for statement in filter(None, map(str.strip, settings[0].split(";"))):
            p.q(statement)
        assert p.q(current) == [(64, 512)]
    finally:
        for name, value in zip(names, before[0]):
            p.q(f"SET GLOBAL {name} = {value}")


@pytest.mark.parametrize("by_position", [True, False])
def test_s3_a_backslash_in_a_name_costs_only_that_file(s3, s3_client, by_position):
    put(s3_client, s3, "m/back\\slash.csv", "id\n1\n")
    select = "s.c1 AS id" if by_position else "s.id AS id"
    config = {"match_columns": "position"} if by_position else {}
    s3.model("m", select, file_format=CSV, batch_max_files=1, **config)
    s3.run()  # a batch, and a first run, with nothing to read
    put(s3_client, s3, "m/good.csv", "id\n2\n")
    s3.run()
    assert s3.q("select id from @m") == [("2",)] and len(s3.rejects()) == 1


@pytest.mark.parametrize("name", ["what?.csv.gz", "what?.csv.zst"])
def test_s3_a_question_mark_in_the_name_of_a_compressed_file(s3, s3_client, name):
    """DuckDB reads what follows the question mark as options, and takes the file for plain text."""
    put(s3_client, s3, f"m/{name}", gzip.compress(b"id\n1\n"))
    put(s3_client, s3, "m/good.csv.gz", gzip.compress(b"id\n2\n"))
    s3.model("m", "s.id AS id", file_format=CSV)
    s3.run()
    assert s3.q("select id from @m") == [("2",)]
    ((rejected, reason),) = s3.rejects()
    assert rejected == name and "question mark" in reason


@pytest.mark.parametrize("name", ["a.csv", "a.csv.gz", "a.json.gz"])
def test_s3_a_file_replaced_before_it_is_read_waits(s3, s3_client, name):
    def write(count: int) -> None:
        line = '{"id":%s}\n' if "json" in name else "%s\n"
        text = ("" if "json" in name else "id\n") + "".join(line % i for i in range(count))
        data = text.encode()
        put(s3_client, s3, f"m/{name}", gzip.compress(data) if "gz" in name else data)

    write(count=1)
    select, kind = ("s.c1 ->> '$.id' AS id", {"type": "json"}) if "json" in name else ("s.id", CSV)
    s3.model("m", select, file_format=kind)
    s3.run(at="new file(s)", action=lambda: write(count=20))
    assert s3.q("select count(*) from @m") == [(0,)] and "changed" in s3.output
    s3.run()
    assert s3.q("select count(*) from @m") == [(20,)]

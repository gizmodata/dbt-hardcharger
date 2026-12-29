<p align="center">
  <a href="https://github.com/gizmodata/hardcharger">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/gizmodata/dbt-hardcharger/main/docs/assets/hardcharger-banner-dark.png">
      <img src="https://raw.githubusercontent.com/gizmodata/dbt-hardcharger/main/docs/assets/hardcharger-banner-light.png" alt="Hardcharger™" width="400">
    </picture>
  </a>
</p>

<p align="center">
  <a href="https://github.com/gizmodata/dbt-hardcharger"><img src="https://img.shields.io/badge/GitHub-gizmodata%2Fdbt--hardcharger-blue.svg?logo=Github" alt="GitHub repository"></a>
  <a href="https://github.com/gizmodata/dbt-hardcharger/actions/workflows/ci.yml"><img src="https://github.com/gizmodata/dbt-hardcharger/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://pypi.org/project/dbt-hardcharger/"><img src="https://img.shields.io/pypi/v/dbt-hardcharger?logo=pypi" alt="PyPI version"></a>
  <a href="https://pypi.org/project/dbt-hardcharger/"><img src="https://img.shields.io/badge/Python-3.11–3.14-3776AB?logo=python&amp;logoColor=white" alt="Python 3.11–3.14"></a>
  <a href="https://pypi.org/project/dbt-hardcharger/"><img src="https://img.shields.io/pepy/dt/dbt-hardcharger.svg" alt="PyPI downloads"></a>
  <a href="https://www.getdbt.com"><img src="https://img.shields.io/badge/dbt--core-1.12-FF694B.svg?logo=dbt&logoColor=white" alt="dbt-core 1.12"></a>
  <a href="https://github.com/gizmodata/hardcharger-adbc"><img src="https://img.shields.io/badge/driver-Hardcharger%20ADBC-f15a24.svg" alt="Hardcharger ADBC driver"></a>
  <a href="https://github.com/gizmodata/chargewire"><img src="https://img.shields.io/badge/protocol-Chargewire-31a8db.svg" alt="Chargewire protocol"></a>
  <a href="https://github.com/gizmodata/hardcharger"><img src="https://img.shields.io/badge/server-Hardcharger-f15a24.svg" alt="Hardcharger"></a>
  <a href="https://github.com/gizmodata/dbt-hardcharger/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-brightgreen.svg" alt="Apache 2.0 license"></a>
  <a href="https://gizmodata.com"><img src="https://img.shields.io/badge/by-GizmoData%E2%84%A2-f15a24.svg" alt="GizmoData™"></a>
</p>

<h3 align="center">Build your dbt project on Hardcharger: remote DuckDB 2.0, over Chargewire.</h3>

---

## 🔌 What is it?

The [dbt](https://www.getdbt.com) adapter for [Hardcharger™](https://github.com/gizmodata/hardcharger),
GizmoData™'s DuckDB 2.0 server. dbt connects through the
[Hardcharger ADBC driver](https://github.com/gizmodata/hardcharger-adbc) (`adbc-driver-hardcharger`),
which speaks [Chargewire](https://github.com/gizmodata/chargewire) over HTTPS: Arrow results, bulk
ingest, TLS by default, and every Hardcharger sign-in.

- 🧱 **Every materialization**: table, view, incremental (`append`, `delete+insert`, `merge`,
  `microbatch`), ephemeral, snapshots (check and timestamp), `external` files written by
  the server (Parquet, CSV, JSON, partitioned, to local disk or object storage), and
  `file_ingest`, which loads new files from object storage once each.
- 🐍 **Python models**, run on the dbt machine with a local DuckDB and shipped to the server by
  bulk ingest; record batch streams are streamed, and `session.remote_sql()` pushes a query
  down to the server.
- 🌱 **Seeds** read by DuckDB's CSV reader (real types and NULLs) and bulk-ingested.
- 🔐 **Every sign-in**: password, access token, client certificate (mutual TLS) and the
  server's browser sign-in.
- 🦆 **DuckLake catalogs**, constraints (enforced), `persist_docs`, `dbt docs generate`,
  `dbt show`, unit tests.

It is the Hardcharger port of [dbt-gizmosql](https://github.com/gizmodata/dbt-gizmosql), and
passes the same dbt adapter test suite ([Testing](#-testing)).

## 📦 Installation

Python 3.11 or newer. From PyPI:

```bash
pip install dbt-hardcharger
```

From the repositories (you need Go and a C compiler for the driver's library):

<!-- test: install -->
```bash
git clone https://github.com/gizmodata/hardcharger-adbc.git
git clone https://github.com/gizmodata/dbt-hardcharger.git
make -C hardcharger-adbc/go lib
python3 -m venv .venv
.venv/bin/pip install --editable hardcharger-adbc/python ./dbt-hardcharger
```

## ⚡ Quick start

A Hardcharger server with a certificate (self-signed here), using the `hardcharger-server`
binary from a [Hardcharger release](https://github.com/gizmodata/hardcharger/releases/latest):

<!-- test: server -->
```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 30 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost -keyout server.key -out server.pem
HARDCHARGER_ADMIN_PASSWORD='change-me' hardcharger-server \
  --tls-cert server.pem --tls-key server.key --database shop.duckdb
```

A dbt project in the same directory. `dbt_project.yml`:

<!-- test: file dbt_project.yml -->
```yaml
name: shop
version: "1.0.0"
profile: shop
models:
  shop:
    +materialized: table
```

`profiles.yml` (dbt reads it from the project directory, or from `~/.dbt/`). TLS is on by
default, and `tls_root_certs` trusts the server's self-signed certificate:

<!-- test: file profiles.yml -->
```yaml
shop:
  target: dev
  outputs:
    dev:
      type: hardcharger
      host: localhost
      port: 31337
      user: hardcharger
      password: "{{ env_var('HARDCHARGER_PASSWORD') }}"
      tls_root_certs: server.pem
      database: shop
      schema: main
      threads: 4
```

Two seeds, `seeds/customers.csv` and `seeds/orders.csv`:

<!-- test: file seeds/customers.csv -->
```csv
id,name,signed_up
1,Ada,2026-01-05
2,Grace,2026-02-11
3,Linus,
```

<!-- test: file seeds/orders.csv -->
```csv
id,customer_id,amount,ordered_at
1,1,120.50,2026-03-01
2,1,35.00,2026-03-04
3,2,410.25,2026-03-09
4,3,15.75,2026-04-10
```

A model, `models/customer_orders.sql`, with tests in `models/schema.yml`:

<!-- test: file models/customer_orders.sql -->
```sql
select
    c.id as customer_id,
    c.name,
    count(o.id) as orders,
    sum(o.amount) as total_amount
from {{ ref('customers') }} c
left join {{ ref('orders') }} o on o.customer_id = c.id
group by all
order by customer_id
```

<!-- test: file models/schema.yml -->
```yaml
models:
  - name: customer_orders
    columns:
      - name: customer_id
        data_tests: [unique, not_null]
```

And a Python model, `models/big_spenders.py`:

<!-- test: file models/big_spenders.py -->
```python
def model(dbt, session):
    dbt.config(materialized="table")
    return dbt.ref("customer_orders").filter(expr="total_amount > 100").order("customer_id")
```

Load the seeds, build the models, run the tests, and look at the result:

<!-- test: shell -->
```bash
export HARDCHARGER_PASSWORD='change-me'
dbt seed
dbt run
dbt test
dbt show --select big_spenders
```

<!-- test: output -->
```text
| customer_id | name  | orders | total_amount |
| ----------- | ----- | ------ | ------------ |
|           1 | Ada   |      2 |       155.50 |
|           2 | Grace |      1 |       410.25 |
```

## 🔐 Profiles and sign-in

| Option | Default | Description |
| --- | --- | --- |
| `host` | (required) | The server's host name. |
| `port` | `31337` | The server's Chargewire port. |
| `database` | the server's | The catalog dbt builds in (also `catalog`, `dbname`). |
| `schema` | the server's | The schema dbt builds in. |
| `auth_type` | `password` (`token` when a `token` is given) | `password`, `token`, `client_certificate` or `external` (browser sign-in). |
| `user`, `password` | | For `auth_type: password`. |
| `token` | | A Hardcharger access token, for `auth_type: token`. |
| `tls` | `true` | `false` for plain HTTP to a development server. dbt-hardcharger never falls back to plain HTTP by itself. |
| `tls_root_certs` | the system's | CA certificates to trust: a file path or PEM text. |
| `tls_skip_verify` | `false` | Don't verify the server's certificate (development only). |
| `tls_client_cert`, `tls_client_key` | | A client certificate and its key (path or PEM), for mutual TLS: with `auth_type: client_certificate` they are the credential; with a password they only admit the connection. |
| `oauth_browser` | the system browser | For `auth_type: external`: the command that opens the sign-in page (the URL is appended), or `none` to print the URL. |
| `external_root` | `.` | Where `external` models write when they don't name a `location` ([below](#-external-files-written-by-the-server)). Resolved on the server. |
| `threads` | `1` | dbt's parallelism. |

**An access token** from somewhere else, for example Hardcharger's token endpoint (here with
the quick start's server):

<!-- test: shell token -->
```bash
export HARDCHARGER_TOKEN=$(curl -s --cacert server.pem https://localhost:31337/chargewire/v1/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"grant_type": "password", "username": "hardcharger", "password": "change-me"}' | jq -r .access_token)
```

<!-- test: profile token -->
```yaml
shop:
  target: dev
  outputs:
    dev:
      type: hardcharger
      host: localhost
      auth_type: token
      token: "{{ env_var('HARDCHARGER_TOKEN') }}"
      tls_root_certs: server.pem
```

**A client certificate** signs in without a password on a server that verifies client
certificates and lets them sign in (here `analyst@example.com`, the certificate's e-mail
address, is an administrator; see Hardcharger's README, "Client certificates as identity"):

<!-- test: server mtls -->
```bash
HARDCHARGER_ADMIN_PASSWORD='change-me' hardcharger-server \
  --tls-cert server.pem --tls-key server.key --mtls-ca-cert ca.pem \
  --mtls-certificate-sign-in --mtls-admin-identities analyst@example.com
```

<!-- test: profile mtls -->
```yaml
shop:
  target: dev
  outputs:
    dev:
      type: hardcharger
      host: localhost
      auth_type: client_certificate
      tls_root_certs: ca.pem
      tls_client_cert: analyst.pem
      tls_client_key: analyst-key.pem
```

**Browser sign-in** through the server's identity provider (a server started with
`--oauth-client-id`), on the server's own port: dbt opens the sign-in page once per run, and
every connection of the run shares that sign-in.

<!-- test: profile external -->
```yaml
shop:
  target: dev
  outputs:
    dev:
      type: hardcharger
      host: localhost
      auth_type: external
      tls_root_certs: ca.pem
```

## 🐍 Python models

Python models run on the dbt machine, in a local DuckDB, so the whole DuckDB Python API is
there; the result goes to Hardcharger by ADBC bulk ingest. `dbt.ref()` and `dbt.source()` fetch
their relation from the server as Arrow and hand it over as a DuckDB relation (with pandas-style
column access). A model may return a DuckDB relation, a pandas DataFrame, a `pyarrow.Table`, or
Arrow record batches:

- a `pyarrow.RecordBatch` or a `pyarrow.RecordBatchReader`;
- a list or a generator of `pyarrow.RecordBatch`es;
- any object with the [Arrow PyCapsule stream protocol](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)
  (`__arrow_c_stream__`, a polars DataFrame for instance).

Readers, generators and stream objects are **streamed** to the server batch by batch, so the
whole result never has to fit in the dbt machine's memory (`models/numbers.py`):

<!-- test: file models/numbers.py -->
```python
import pyarrow as pa


def model(dbt, session):
    dbt.config(materialized="table")
    schema = pa.schema(fields=[("id", pa.int64()), ("label", pa.string())])

    def batches():
        for start in (0, 1000, 2000):
            ids = list(range(start, start + 1000))
            yield pa.record_batch(data={"id": ids, "label": [f"n{i}" for i in ids]}, schema=schema)

    return pa.RecordBatchReader.from_batches(schema=schema, batches=batches())
```

dbt wants `model()` itself to `return` once, so the `yield`s go in an inner function. A stream
with no rows still creates its (empty, typed) table; an empty list or generator has no schema,
so return an empty `RecordBatchReader` or `Table` with an explicit schema instead.

**Streaming from another database.** A returned reader is read *after* `model()` returns, so its
source must still be open then. A reader from an ADBC `cursor.fetch_record_batch()` closes with
its cursor, so don't `return` it from inside a `with` block (the model fails with "returned a
record batch stream that was already closed"): **`yield`** it instead. dbt-hardcharger streams
the reader, then resumes the generator, and the `with` block closes the connection. Any ADBC
driver works; here the source is another Hardcharger server (`models/copied_orders.py`):

<!-- test: file models/copied_orders.py -->
```python
import os

from adbc_driver_hardcharger import dbapi as hardcharger


def extract(query):
    with (
        hardcharger.connect(
            uri=os.environ["SOURCE_URI"],
            username=os.environ["SOURCE_USERNAME"],
            password=os.environ["SOURCE_PASSWORD"],
            tls_root_certs=os.environ["SOURCE_TLS_ROOT_CERTS"],
        ) as conn,
        conn.cursor() as cursor,
    ):
        cursor.execute(operation=query)
        yield cursor.fetch_record_batch()  # `yield`, not `return`


def model(dbt, session):
    dbt.config(materialized="table")
    return extract(query="select * from shop.main.orders")
```

This works for incremental models too, and an empty result still creates the (empty) table. To
collect the whole result first instead, `return cursor.fetch_arrow_table()`.

**Pushing a query down with `session.remote_sql()`.** `dbt.ref("big_table").filter(...)` brings
the whole table to the dbt machine before filtering it. `session.remote_sql(query)` runs the
query on the server, and only its result crosses the network (`models/large_orders.py`):

<!-- test: file models/large_orders.py -->
```python
def model(dbt, session):
    dbt.config(materialized="table")
    orders = f"{dbt.this.database}.{dbt.this.schema}.orders"
    # Runs on the Hardcharger server; only the matching rows come back.
    return session.remote_sql(query=f"select * from {orders} where amount > 100")
```

It returns a local DuckDB relation (chain `.filter()`, `.project()`, `.df()`, ...). The rest
of `session` is the local DuckDB connection (`session.sql()`, `session.register()`, ...).

**Incremental Python models.** Python results are staged through ADBC, then applied with
the same strategy macros as SQL models. Set `incremental_strategy="merge"` and a
`unique_key` to update matching rows and insert new rows. With no explicit strategy, a
`unique_key` selects MERGE; without a key, the default is append. `delete+insert` deletes
all target rows matching the incoming keys before inserting the new rows.

Writes use DuckDB's `BY NAME` clauses, so column order can differ. Python models honor
`merge_update_columns`, `merge_exclude_columns`, incremental predicates and
`on_schema_change`. With the default `on_schema_change="ignore"`, only shared columns are
written: historical target columns remain, omitted columns keep their values on MERGE
updates, and inserted rows use the target's defaults (or NULL) for omitted columns. Use
`append_new_columns` or `sync_all_columns` to apply schema changes, or `fail` to reject them.
`full_refresh=False` still prevents `--full-refresh` from rebuilding a historical model.

## Incremental model options

SQL and Python incremental models accept dbt-duckdb's MERGE settings. For example, this
configuration updates an existing order only when the incoming record is newer and inserts
new orders only when they are active.

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    merge_update_condition='DBT_INTERNAL_SOURCE.updated_at > DBT_INTERNAL_DEST.updated_at',
    merge_insert_condition='DBT_INTERNAL_SOURCE.active'
) }}
```

Use `merge_update_set_expressions` for per-column assignments. Use `merge_clauses` for ordered
`when_matched` and `when_not_matched` actions, including deletes. Their `mode` says how the
columns of an update or insert are matched: `by_name`, `by_position`, `explicit` (listed columns), or
`star` (`UPDATE SET *`, `INSERT *`), which writes by position too. If the columns of the model don't have the
names of the table's, in the same order, a `star` action stops the run with an error; use `by_name`. `merge_on_using_columns`
selects join keys, and `merge_returning_columns` adds SQL `RETURNING` on native DuckDB tables.
Append models accept `incremental_predicates` to filter rows from the incoming batch.

## Table functions

A SQL model with `{{ config(materialized='table_function', parameters=['minimum_amount']) }}`
can reference `minimum_amount` in its query. Call it from another model with
`select * from {{ ref('orders_above') }}(100)`. Omit `parameters` for a zero-argument function
and call it with `()`.

## 🌱 Seeds

Seeds are read by DuckDB's CSV reader on the dbt machine and bulk-ingested: empty fields become
`NULL` (not the text `'null'`), dates are `DATE`, integers `BIGINT`, and so on. `column_types`
and `delimiter` work as in other adapters, and it is much faster than dbt's default batches of
`INSERT`s.

## Reading external sources

Set `config.meta.external_location` on a source to read files through `source()`. Hardcharger
reads the files on the server using its filesystem or object storage credentials.

```yaml
sources:
  - name: sales
    config:
      meta:
        external_location: "read_parquet('s3://bucket/sales/{name}/**/*.parquet', hive_partitioning=true)"
    tables:
      - name: orders
```

`{{ source('sales', 'orders') }}` expands to the `read_parquet(...)` call with `orders` in
the path. A location can also be a bare file path. Templates accept `{name}`, `{identifier}`,
`{schema}`, and `{database}`. Set the same key on an individual table to override the source
default. Configure `loaded_at_field` and freshness thresholds to run `dbt source freshness`
against the files.

Projects can also set `external_location` directly under `config`. Direct config properties
take precedence over the merged metadata. Templates can reference custom properties, for
example `{region}`. The default formatter uses braces. Set `formatter: oldstyle` to use
`%(name)s` or `formatter: template` to use `${name}`. These forms also allow literal braces
in a table function's SQL arguments.

## Loading files once each

`materialized='file_ingest'` loads new files from object storage into a table: each file once, recorded in a
ledger table in the same transaction as its rows, as Snowflake's `COPY INTO` does. Bad rows can be
skipped and counted. A file is loaded only if every record in it became a row or was rejected.

Create the ledger before the models run, in `dbt_project.yml`:

<!-- test: project -->
```yaml
on-run-start:
  - "{{ file_ingest_setup() }}"
```

`models/loaded_orders.sql`:

<!-- test: model loaded_orders -->
```sql
{{ config(
    materialized='file_ingest',
    location='s3://my-bucket/orders/',
    file_format={'type': 'csv', 'skip_header': 1, 'quote': '"'},
    on_load_error='skip_row'
) }}
select
    s.metadata_filename as file_name,
    cast(s."Order ID" as bigint) as order_id,
    cast(s.status as varchar) as status
from {{ external_stage() }} as s
```

Columns are matched by the names in each file's header, so a column that the sender adds or moves
doesn't shift the others, and a file that lacks one is reported instead of loaded wrong. A model that
reads `s.c1`, `s.c2`, ... must list the header (`header_columns`), or ask for positions with
`match_columns='position'`. Files without a header are read by position. A header whose names have line
breaks in quotes is one header, however many lines it takes.

[docs/file-ingest.md](https://github.com/gizmodata/dbt-hardcharger/blob/main/docs/file-ingest.md)
has all options, JSON, renamed columns, operating it, and the differences from `COPY INTO`.

## 📤 External files written by the server

`materialized='external'` writes a model to Parquet, CSV or JSON files with DuckDB's `COPY`, and
creates a view over them for downstream models to `ref()`. The config is
[dbt-duckdb](https://github.com/duckdb/dbt-duckdb?tab=readme-ov-file#writing-to-external-files)'s.
**The `COPY` runs on the Hardcharger server, not on the dbt machine**: paths are the server's,
and so are the credentials for object storage (`s3://`, `gs://`, `azure://`, ...). That's
usually what you want: the server has the CPUs, the network and the cloud role, and the result
never travels to the dbt machine and back.

`models/orders_export.sql` writes `orders_export.parquet` in `external_root` (by default the
server's working directory); `models/orders_by_month.sql` writes one zstd Parquet directory per
month:

<!-- test: file models/orders_export.sql -->
```sql
{{ config(materialized='external') }}
select * from {{ ref('orders') }}
```

<!-- test: file models/orders_by_month.sql -->
```sql
{{ config(
    materialized='external',
    options={'partition_by': 'month', 'compression': 'zstd'}
) }}
select *, strftime(ordered_at, '%Y-%m') as month from {{ ref('orders') }}
```

| Option | Default | Description |
| :---: | :---: | --- |
| `location` | [`external_location`](https://github.com/gizmodata/dbt-hardcharger/blob/main/dbt/include/hardcharger/macros/utils/external_location.sql) | The server-side path or URI to write. |
| `format` | `parquet` | `parquet`, `csv` or `json`; inferred from the `location`'s extension when not given. |
| `delimiter` | `,` | The CSV field delimiter. |
| `options` | `{}` | Other options for DuckDB's `COPY`: `compression`, `partition_by`, `codec`, `per_thread_output`, ... |
| `parquet_read_options` | `{'union_by_name': False}` | Options for `read_parquet()` in the view. |
| `csv_read_options` | `{'auto_detect': True}` | Options for `read_csv()`. |
| `json_read_options` | `{'auto_detect': True}` | Options for `read_json()`. |

A single-file `COPY` doesn't create directories, so the directory of a `location` (or
`external_root`) must exist on the server; object storage URIs have no directories to create.
External models are always rebuilt in full (no incremental strategies), and dbt-duckdb's
client-side `plugin` and `glue_register` options are refused with an error.

## 🦆 DuckLake catalogs

Set `database` to a [DuckLake](https://ducklake.select/) catalog attached to the server and dbt
builds there. dbt-hardcharger finds DuckLake catalogs in `duckdb_databases()` and works around
what DuckLake doesn't support: it replaces relations without `DROP ... CASCADE`, creates only
`NOT NULL` contract constraints (the others, and the `indexes` config, are skipped with a
warning; `warn_unsupported: false` silences one), so a shared `schema.yml` still builds.

Set `partitioned_by` (alias `partition_by`) and/or `sorted_by` (alias `sort_by`) on SQL or
Python table and incremental models to control physical layout. For example,
`{{ config(materialized='table', partitioned_by=['day(event_time)'], sorted_by=['order_id']) }}`
creates an empty DuckLake table, applies the layout, and then loads the rows. A full refresh
reapplies the configuration. Normal incremental writes use the existing layout.

DuckLake holds its metadata transaction open, with its Postgres session idle, for the whole of
a write, and a streamed Python model result keeps it open while the *source* produces its
batches. A metadata server whose `idle_in_transaction_session_timeout` is shorter kills the
write at commit (`Failed to commit: Failed to execute query "ROLLBACK": `; the adapter adds a
hint). Raise the timeout for the catalog's role (`ALTER ROLE <catalog_role> SET
idle_in_transaction_session_timeout = '2h'`), or return `cursor.fetch_arrow_table()` instead of
streaming from a slow source.

## 🧩 Also

- **Constraints**: `check`, `not_null`, `unique`, `primary_key` and `foreign_key`, all enforced.
- **Documentation**: `persist_docs` (`COMMENT ON` relations and columns) and `dbt docs generate`.
- **Macros**: DuckDB versions of `dateadd`, `last_day`, `listagg` and `split_part`.
- **Grants**: dbt's `grants` config isn't applied yet (dbt-hardcharger warns); run Hardcharger
  `GRANT` statements in a `post-hook` meanwhile.
- **Transactions**: every statement commits on its own (autocommit), as in dbt-gizmosql.

## 🔁 Coming from dbt-gizmosql

The same features and macros; the profile changes:

| dbt-gizmosql | dbt-hardcharger |
| --- | --- |
| `type: gizmosql` | `type: hardcharger` |
| `use_encryption` (`use_tls`), on by default | `tls`, on by default |
| `tls_skip_verify` (`disable_certificate_verification`) | `tls_skip_verify` |
| (none) | `tls_root_certs`, `tls_client_cert`, `tls_client_key` |
| `auth_type: external` | `auth_type: external` (and `oauth_browser`), on the server's own port |
| (none) | `auth_type: token` with `token`, `auth_type: client_certificate` |
| `adbc_driver_gizmosql` in Python models | `adbc_driver_hardcharger` |

Compared with the dbt-gizmosql 1.12.7 source, Hardcharger also fixes Python incremental
models that unconditionally appended results: Python now honors its configured strategy.

## 🧪 Testing

The suite is dbt's adapter test suite ([dbt-tests-adapter](https://github.com/dbt-labs/dbt-adapters/tree/main/dbt-tests-adapter)),
dbt-gizmosql's own tests, sign-in tests and this README: its marked examples run as written
against real servers (`tests/functional/test_readme.py`), and CI installs the package with the
[Installation](#-installation) commands. The tests start `hardcharger-server` processes on
free loopback ports from `DBT_HARDCHARGER_TEST_SERVER_BINARY`; without it they fail, never skip.
The S3 tests need an S3 gateway at `DBT_HARDCHARGER_TEST_S3_ENDPOINT` (default `127.0.0.1:9000`).

On a Mac (or anywhere with Docker), `scripts/test-in-docker.sh` runs it all in a Linux container,
with the server from `ghcr.io/gizmodata/hardcharger:main` and the driver built from the
hardcharger-adbc commit pinned in `.github/hardcharger-adbc.ref`:

```bash
DBT_HARDCHARGER_TEST_ADBC_SRC=~/git/hardcharger-adbc scripts/test-in-docker.sh -n 6
```

The driver stays pinned: to move to a newer hardcharger-adbc, change the commit in
`.github/hardcharger-adbc.ref` on its own, and merge it only with a green CI run.

Lint, format and type checks: `ruff check .`, `ruff format --check .` and `mypy`.

## 📦 Releasing

[Semantic versioning](https://semver.org) and [CHANGELOG.md](https://github.com/gizmodata/dbt-hardcharger/blob/main/CHANGELOG.md). A `vX.Y.Z` tag runs
the whole CI on the tagged commit (`release.yml` calls `ci.yml`), then builds the wheel and
sdist, publishes to PyPI and creates a GitHub Release with the tag's CHANGELOG section and
the distribution files attached.

## 📄 License

Apache License 2.0; see [LICENSE](https://github.com/gizmodata/dbt-hardcharger/blob/main/LICENSE).

---

<p align="center">
  <a href="https://gizmodata.com"><img src="https://raw.githubusercontent.com/gizmodata/dbt-hardcharger/main/docs/assets/gizmodata-logo.png" alt="GizmoData™" width="56"></a><br>
  <sub>Built by <a href="https://gizmodata.com">GizmoData™</a></sub>
</p>

<p align="center"><sub>Hardcharger™ and GizmoData™ are trademarks of GizmoData LLC. dbt is a trademark of dbt Labs, Inc.</sub></p>

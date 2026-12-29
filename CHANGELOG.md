# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.4.1] - 2026-12-29

### Fixed

- `file_ingest` with `header_search` rejects a file in which two lines could be the header, such as
  a list of columns above the real one. It took the first, so values could land in the wrong
  columns.
- `file_ingest_seed` on a table without a `metadata_file_last_modified` column marks the files in
  the version that is in storage now, and warns. A file that was replaced later was never loaded.

### Changed

- `header_search` warns if the lines that it skips above the header look like rows of a small table.
- With `header_search` set, every file is read a second time to look for another header, not only
  those without a header where `skip_header` says.

## [2.4.0] - 2026-12-29

### Added

- SQL models can use `materialized='file_ingest'` to load new CSV and JSON files from object
  storage into a DuckDB or DuckLake table, each file once. A ledger table records every file in the
  same transaction as its rows. Bad rows can be skipped and counted. Irregular CSV files are read by
  an exact parser, and a file is loaded only if every record in it became a row or was rejected.
  Compressed files up to 1 GB that were cut short are rejected. A file that is replaced after it was
  loaded is loaded again, and the rows of its old version stay. See
  [docs/file-ingest.md](https://github.com/gizmodata/dbt-hardcharger/blob/main/docs/file-ingest.md).
- `file_ingest` matches the columns of files with a header by name: read `s."Order ID"`, or list
  the header in `header_columns` and read `s.c1`. Reading such files by position must be asked for
  with `match_columns='position'`; a model that says neither is refused. So is one that doesn't say
  with `skip_header` whether its files have a header. Names compare without case and with any run of
  blanks and line breaks as one blank, and a header whose names have line breaks is one record,
  however many lines it has. With `header_columns`, a file that has only few of the columns a model
  reads still loads if the list explains nearly all of its own names.
- `file_ingest` can load files that have a column more than once: name it in `header_repeats`. The
  first copy is read, and a row whose copies differ is rejected.

### Changed

- Require the latest releases of the dependencies: `dbt-core` 1.12.8, `dbt-adapters` 1.25,
  `adbc-driver-hardcharger` 2.7.3, `pyarrow` 27, `duckdb` 2.0.1 and `pandas` 3.1.2. This version
  can't share an environment with `dbt-gizmosql` 1.12.7, which needs `dbt-adapters` 1.24: use
  separate environments, or stay on 2.3.1 there.
- The names `file_ingest` (materialization) and `external_stage` (macro) are now the package's. A
  project's own `{% materialization file_ingest, default %}` is no longer used, because dbt prefers
  the one for the adapter. To keep yours, declare it with `adapter='hardcharger'`. A project's own
  macro named `external_stage` still wins.
- An incremental model whose `merge_clauses` use mode `star` stops with an error if its columns don't
  have the names of the table's, in the same order. `star` writes by position, so the values went
  into the wrong columns without a word. Use mode `by_name`. With the same columns nothing changes.

## [2.3.1] - 2026-12-23

### Fixed

- `--empty` and `--sample` work with models that alias a `ref()` or `source()`
  (`from {{ ref('x') }} as x`); dbt's own alias made that a syntax error.
- `dbt seed --empty` creates the seed tables without rows. It loaded the whole file.
- Seed files with rows that leave out trailing fields load, with NULL for the missing fields.
- Stopping a run (Ctrl-C, `--fail-fast`) cancels its statements on the server. They kept running
  there after dbt printed `CANCEL`.
- On Linux with polars installed, dbt reacts to Ctrl-C at once instead of when the running model ends.

## [2.3.0] - 2026-12-08

### Added

- Read external files through dbt sources with `meta.external_location`. Source and table
  locations support file paths, table functions and placeholders for the source name,
  identifier, schema and database. Table settings override source defaults, and
  `dbt source freshness` can query the files using a configured `loaded_at_field`.
  [Issue #2](https://github.com/gizmodata/dbt-hardcharger/issues/2)
- Accept direct `config.external_location`, custom formatting values, and dbt-duckdb's
  `oldstyle` and `template` source formatters.
- Incremental MERGE supports conditional updates and inserts, update expressions, custom
  matched and unmatched actions, join columns, and returning columns. Append models can
  filter incoming rows with `incremental_predicates`.
- DuckLake SQL and Python tables can set partition keys and sort columns before their first
  write, including on full refresh. The same options apply to incremental models.
- SQL models can use `materialized='table_function'` and take parameters from downstream
  `ref()` calls.

### Changed

- Seed CSVs use DuckDB's relation API to export Arrow data without an extra row copy.
- Class- and session-scoped adapter test fixtures use static methods when they need no
  instance state.

## [2.2.0] - 2026-11-05

### Changed

- Require `adbc-driver-hardcharger` 2.3.0 (on the Chargewire ADBC driver 2.2.0); CI tests the
  driver built from its v2.3.0 release commit.
- A dbt run that connects to a stopped GizmoData Cloud cluster now waits while the cluster
  starts again, instead of failing: the driver retries the server's `server_resuming` answer
  (503 with `Retry-After`), sign-in included, for up to 600 seconds.

### Fixed

- From the driver: when the server replaces a lost session (an idle eviction, or
  `session_ended` with `token_expired` or `idle_in_transaction`), the new session gets the
  connection's settings and session/query tags again instead of the server's defaults. dbt's
  own connections set none of these; a Python model's own `adbc_driver_hardcharger` connection
  that calls `set_setting()` or `set_query_tag()` keeps them.

## [2.1.0] - 2026-10-29

### Changed

- dbt-hardcharger now uses the Chargewire protocol and drivers, the new name of the protocol
  `adbc-driver-hardcharger` speaks. Nothing changes in profiles, and it still works with
  Hardcharger servers released before the rename.
- Require `adbc-driver-hardcharger` 2.1.0, the first driver release that speaks Chargewire;
  CI tests the driver built from its v2.1.0 release commit, against Hardcharger 2.3.0.
- The README's access-token example calls the server's renamed API root
  (`/chargewire/v1/auth/token`), served by Hardcharger 2.3.0 and newer.

## [2.0.2] - 2026-10-22

### Fixed

- Python incremental models honor `merge`, `delete+insert`, `append` and custom strategy
  macros instead of always appending. Apply unique keys, column update/exclusion configs,
  predicates and schema-change policies through the SQL strategy macros.
- Match incremental columns by name with DuckDB's INSERT / MERGE BY NAME clauses.
  Python extracts can omit historical target columns without a column-count error under
  the default `on_schema_change=ignore`; preserve historical rows and `full_refresh=False`.

### Added

- SQL and Python strategy regression tests, including MERGE updates, composite keys,
  reordered columns, schema policies and a 22-column target receiving a 19-column extract.
- Retain the original GizmoSQL Flight SQL error fixture alongside the Hardcharger variants,
  covering every test case collected by dbt-gizmosql 1.12.7.

### Changed

- Tagged releases publish automatically after the full unit/integration CI and distribution
  checks pass. Remove the separate human approval job and its environment reviewer requirement;
  retain PyPI trusted publishing and the tag restrictions.

## [2.0.1] - 2026-10-22

### Documentation

- Add a total PyPI downloads badge to the README and PyPI description.
- Fix the banner and footer logos on PyPI with absolute image URLs, and make repository file links absolute.

### Fixed

- CI's README installation check reads the package version instead of expecting 2.0.0.
- Handle a missing Arrow result explicitly when reading seed CSVs, matching DuckDB 2.0's
  optional return type and keeping the type checks valid with the latest dependency.

## [2.0.0] - 2026-10-21

### Changed
- Require the released Hardcharger ADBC 2.0.0 driver and test the final driver implementation.

The first release: the Hardcharger™ port of
[dbt-gizmosql](https://github.com/gizmodata/dbt-gizmosql) 1.12.7. Its version follows the
Hardcharger server's (2.0.0); the 0.1.0 builds before it were never published.

### Added

- The `hardcharger` dbt adapter (`type: hardcharger`) on
  [adbc-driver-hardcharger](https://github.com/gizmodata/hardcharger-adbc): `hardcharger://`
  URIs, port 31337, TLS on by default (`tls: false` for plain HTTP; it never falls back by
  itself).
- Everything dbt-gizmosql 1.12.7 does: table, view, incremental (`append`, `delete+insert`,
  `merge`, `microbatch`) and ephemeral models, snapshots, the server-side `external`
  materialization (Parquet, CSV, JSON, partitioned, object storage), Python models (local
  DuckDB, record batch streams, yielded ADBC readers, `session.remote_sql()` pushdown), seeds
  read by DuckDB's CSV reader and bulk-ingested, DuckLake catalogs, enforced constraints,
  `persist_docs`, `dbt docs generate`, `dbt show` on Python models, unit tests and the DuckDB
  utility macros.
- Sign-in: `auth_type` `password`, `token` (a Hardcharger access token), `client_certificate`
  (mutual TLS: `tls_client_cert` and `tls_client_key`, no password) and `external` (the server's
  browser sign-in on the server's own port, with `oauth_browser`). A browser sign-in happens
  once per dbt process: every connection of the run shares it (dbt opens five for a one-model
  run, which would otherwise be five sign-ins).
- TLS settings: `tls_root_certs`, `tls_skip_verify`, and the client certificate's
  `tls_client_cert` / `tls_client_key`, each a path or PEM text.
- Profile checks before anything is sent: an unknown `auth_type`, a password with a token or a
  certificate sign-in, a certificate without its key, TLS files with `tls: false`, browser
  settings without `auth_type: external`, each with a message naming the setting.
- A connection to a server that isn't Hardcharger (ADBC vendor name) is refused.

### Changed (from dbt-gizmosql)

- Profile names: `tls` replaces `use_encryption`/`use_tls`, and dbt-gizmosql's
  `disable_certificate_verification` alias is gone (`tls_skip_verify`).
- dbt's `grants` config warns that it isn't applied yet (dbt-gizmosql said GizmoSQL doesn't
  support grants; Hardcharger has `GRANT`, the adapter doesn't apply it yet).

### Tests and CI

- dbt's adapter test suite (dbt-tests-adapter 1.20) and dbt-gizmosql's own tests, against real
  `hardcharger-server` processes from `ghcr.io/gizmodata/hardcharger:main`, over TLS with a
  certificate the tests verify: the same 184 tests pass as in dbt-gizmosql, with the same 3
  skipped (they still fail on Hardcharger for the same reasons: DuckDB's parser, and the
  client-side CSV reader's integer width).
- Sign-in tests against real servers: password over TLS and plain HTTP, a token, a client
  certificate and the browser sign-in (with a mock identity provider), each with a refusal twin
  that checks the reason (an untrusted certificate, TLS against a plain-HTTP server, a wrong
  password, a bad token, an unknown certificate identity, a rejected browser sign-in).
- The README's examples run as written (`tests/functional/test_readme.py`), and CI installs with
  the README's Installation commands.
- The S3 test uses a Versity S3 gateway the workflow starts, and checks the object through the
  S3 API (boto3) instead of the gateway's disk.
- The tests read only `DBT_HARDCHARGER_TEST_*` variables, dial `127.0.0.1`, and fail, never
  skip, without a server or S3 gateway.
- CI: the README install, ruff (lint and format), mypy, Python 3.11 to 3.14, and a
  lowest-dependencies job; `release.yml` runs all of it on the tagged commit before building and
  publishing to PyPI through trusted publishing (the `pypi` environment, after an approval on
  the `release` environment) and creating a GitHub Release. The build refuses to go on while
  the `adbc-driver-hardcharger` floor in `pyproject.toml` is not on PyPI, and checks that the
  wheel depends on the driver by that plain floor, never by CI's git pin.
- The repository's public files: NOTICE (naming dbt-gizmosql as the origin), CONTRIBUTING.md with
  the Developer Certificate of Origin sign-off, SECURITY.md, CODE_OF_CONDUCT.md, the LICENSE
  copyright line, and https clone URLs in the README.
- The driver is built from the hardcharger-adbc commit pinned in `.github/hardcharger-adbc.ref`
  (`13f4eb4`: Chargewire protocol 1.0.0, on chargewire-adbc `a81c326`, tested against
  `hardcharger-server` 2.0.0-rc.1); moving the pin is its own change, merged with a green CI run.
  With it, browser sign-in runs on the server's own port (Chargewire spec §4.3): the profile's
  `oauth_url` and `oauth_port` are gone (an `oauth_browser` without `auth_type: external` is
  still refused), and a plain-HTTP server reached with TLS is refused with the driver's own
  message ("speaks plain HTTP, not TLS").
- `scripts/test-in-docker.sh` runs the suite in a Linux container on a laptop, with the server
  from the `:main` image and the driver built at the pinned commit.

### Documentation

- The README banner is the new Hardcharger™ logo, the bull mascot lockup in a light and a dark
  version that follows the reader's color scheme, in place of the GizmoData banner card.

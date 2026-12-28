# file_ingest: load files from object storage once each

`materialized='file_ingest'` is the counterpart of Snowflake's external stage plus `COPY INTO` for dbt on Hardcharger.
It lists a location, loads the files it has not loaded before, and records them in a ledger table in the same
transaction as the data. It reads CSV and JSON, from S3 or any other place the server can read, into a native DuckDB
table or a DuckLake one.

## Usage

Create the ledger once, before the models run (`dbt_project.yml`). Models can't do it themselves: several threads
creating the same table at once fail.

<!-- test: project -->
```yaml
on-run-start:
  - "{{ file_ingest_setup() }}"
```

A model:

<!-- test: model orders -->
```sql
{{ config(
    materialized   = 'file_ingest',
    location       = 's3://my-bucket/orders/',
    file_pattern   = '.*orders_[0-9]{8}[.]csv',
    file_format    = {'type': 'csv', 'skip_header': 1, 'quote': '"', 'null_if': '', 'trim_space': true},
    on_load_error  = 'skip_row'
) }}
SELECT s.metadata_filename AS file_name
     , s.metadata_file_row_number AS file_row_number
     , s.metadata_file_last_modified AS file_last_modified
     , CAST(s."Order ID" AS BIGINT) AS order_id
     , CAST(s.status AS VARCHAR(20)) AS status
  FROM {{ external_stage() }} AS s
```

The server needs access to the bucket: a DuckDB secret, created on the server or in `on-run-start`.

The fields of a CSV file are text. They are called by their names in the file's header, or `c1`, `c2`, … by position; see
[Which column is which](#which-column-is-which). A JSON document is `c1`; read it with `s.c1 ->> '$.path'`. The model must
be a single `SELECT` of expressions over the stage: no join, `WHERE`, `GROUP BY` or `DISTINCT`, and no subquery with
`on_load_error = 'skip_row'`. Do those in the next model.

Metadata columns: `metadata_filename` (key without the bucket), `metadata_file_row_number` (first data row = 1),
`metadata_file_last_modified` (UTC), `metadata_file_content_key`, `metadata_start_scan_time`. DuckDB does not expose the
ETag, so `metadata_file_content_key` is computed from the listing and its values differ from Snowflake's.

| Config | Default | Meaning |
|---|---|---|
| `location` | required | Folder. A missing final `/` is added |
| `file_pattern` | all files | RE2 regex that must match the whole path below `location` |
| `list_glob` | from the pattern | Glob below `location` that limits the listing, e.g. `'2026/**'` |
| `file_format` | csv | `type`, `delimiter`, `skip_header`, `quote`, `null_if`, `trim_space`, `encoding`, `replace_invalid_characters`, `escape_unenclosed_field`. An unknown key is an error |
| `on_load_error` | `abort` | `abort`: any bad row fails the model and nothing is loaded. `skip_row`: bad rows are counted and left out |
| `on_schema_change_mode` | `append_new_columns` | or `sync_all_columns`; see below |
| `drop_removed_columns` | false | With `sync_all_columns`, drop removed columns that still hold values |
| `match_columns` | `name` | For files with a header: `name`, or `position` to read `cN` as the Nth field whatever the header says; see below |
| `header_aliases` | none | Other names of columns that the `SELECT` reads by name: `{'zip': ['postal_code']}` |
| `header_columns` | none | The whole header, in order, which gives `c1`, `c2`, … their names; see below |
| `header_ignore` | none | Names of columns you know about and don't want |
| `row_layouts` | none | The layouts of rows that are not as wide as their file's header; see below |
| `header_search` | 0 | Look for the header in this many lines from the top, if it is not where `skip_header` says; see below |
| `headerless_layout` | none | The columns of files that have no header; see below |
| `on_header_mismatch` | `reject` | With `header_columns`: `reject` leaves out a file whose header can't be matched with certainty, `position` reads it by position |
| `ci_mode_enabled` | true | Obey the newest-files limit below |

### Which column is which

If a sender adds a column in the middle of a file, every later column moves. A model that reads the fifth field then
loads the wrong values without an error. So a file with a header (`skip_header` of 1 or more; the last skipped line is
the header) is read by name, and by position only if the model says so. There are three ways to write a model:

| | In the `SELECT` | Config |
|---|---|---|
| **By name** | `s."Order ID"`, `s.status` | nothing, or `header_aliases` |
| **By name, with the header listed** | `s.c5`, `s.status`, or both | `header_columns` |
| **By position** | `s.c5` | `match_columns = 'position'` |

A model that has a header, reads `cN` and says neither is refused with an error that names these ways. Files without a
header have only positions, so `cN` needs no setting there, but the model has to say so: `skip_header: 0`. A CSV model
that reads `cN` with neither `skip_header` nor `match_columns = 'position'` is refused.

Names are compared without case and surrounding blanks. Write a name in double quotes if it isn't a plain SQL name. With
the stage's alias (`s.status`) a name always means the column of the file. A name without it can also be an alias defined
earlier in the same `SELECT`. As in SQL the column wins, if `header_columns` has that name. Without `header_columns`
nobody knows whether the files have such a column, so the model is refused, unless the alias is that same column:
write `s.status`, or repeat the expression that the alias stands for. `c1`, `c2`, … and the metadata columns are
reserved: to read a column that is really called `c7`, use `header_columns`.

#### By name

<!-- test: model customers -->
```sql
{{ config(
    materialized   = 'file_ingest',
    location       = 's3://my-bucket/customers/',
    file_format    = {'type': 'csv', 'skip_header': 1, 'quote': '"'},
    header_aliases = {'zip': ['postal_code', 'post code']},
    on_load_error  = 'skip_row'
) }}
SELECT s.metadata_filename AS file_name
     , CAST(s."Customer ID" AS BIGINT) AS customer_id
     , CAST(s.zip AS VARCHAR) AS zip
  FROM {{ external_stage() }} AS s
```

The model names only what it reads. Other columns are not loaded and not mentioned in the log, so nobody knows which
column belongs next to which. That is why a **missing** column is treated with more care than with a listed header:

| A file whose header | is loaded | Log |
|---|---|---|
| has every name, in any order, with any other columns | yes | |
| uses an alias | by name | says so |
| lacks a name, and has other columns | **not**: one of them may be the missing one under a new name | warning that lists them |
| lacks a name, and has no other columns | with NULL in that column | says so |
| has a name twice | **not** | warning |
| has a NUL byte in it (is the file UTF-16?), or a CR that does not end the line | **not** | warning |
| has fewer than half of the names, or can't be parsed | **not**, unless `header_search` or `headerless_layout` fits: it is another kind of file or has no header | warning, without showing the line, which may be data |

If a file is left out because it lacks a name, add the new name to `header_aliases` if the column was renamed. If such
files never had the column, list the header in `header_columns`, or put the columns it could be mistaken for in
`header_ignore`; then it is NULL.

#### By name, with the header listed

<!-- test: model customers_listed -->
```sql
{{ config(
    materialized   = 'file_ingest',
    location       = 's3://my-bucket/customers/',
    file_format    = {'type': 'csv', 'skip_header': 1, 'quote': '"'},
    header_columns = ['customer id', 'name', ['zip', 'postal_code', 'post code'], 'city'],
    header_ignore  = ['internal_note'],
    on_load_error  = 'skip_row'
) }}
SELECT s.metadata_filename AS file_name
     , CAST(s.c1 AS BIGINT) AS customer_id
     , CAST(s.c3 AS VARCHAR) AS zip
     , CAST(s.city AS VARCHAR) AS city
  FROM {{ external_stage() }} AS s
```

`c3` is the column that the file calls `zip`, `postal_code` or `post code`, wherever it is; `s.zip` is the same column.
List every column of the header, also those the model doesn't read. Aliases go in the list, not in `header_aliases`. To
read a new column, append its name to the list and use the next number, even if the files have it in the middle.

Use this for a model that already reads `cN`, for a header with the same name twice, for files that lack some of the
columns, and to hear about new ones.

| A file whose header | is loaded | Log |
|---|---|---|
| is the listed one | yes | |
| lacks a column | with NULL in that column | says so |
| has an unknown column | without it | **warning** with the name, once per run, until it is in `header_columns` or `header_ignore` |
| has the columns in another order | by name | |
| uses an alias | by name | says so |
| lacks a column and has an unknown one in the same place | **not**: it may have been renamed. Add the new name as an alias, or to `header_ignore` if it is another column | warning |
| has a name more or less often than the list (two aliases of one column count as twice) | **not** | warning |
| has fewer than half of the names the model reads, or can't be parsed | **not**, unless `header_search` or `headerless_layout` fits: it is another kind of file or has no header | warning, without showing the line, which may be data |

- Only columns the model reads can cause a rejection. "The same place" means between the same neighbours; if those are in
  another order, anywhere in the file. A column that was renamed *and* moved looks like one missing and one unknown
  column: it becomes NULL, and the log names both.
- A name that the list has twice, and the file too, is matched in order.
- A NUL byte in the header, or a CR that does not end its line, rejects the file here too.

For both ways by name:

- **Rejected files** get a ledger row with `event = 'reject'` and the reason in `first_error`. They don't count as loaded:
  every run tries them again, so they load by themselves once the configuration fits. With `on_load_error: abort` the
  run fails instead.
- **Header names in the log and the ledger** are shown without control characters.
- **`on_header_mismatch: position`** (only with `header_columns`) reads the rejected cases by position, with a warning.
- **Rows wider or narrower than their own header** are not rejected: fields are counted from
  the left, missing ones are NULL and surplus ones are ignored. The log warns with the number of rows and the ledger's
  `layout` says how wide they are. If such rows have a layout of their own, set `row_layouts`; see below.
- The ledger's `layout` column describes the header of each file: `expected` if it is the one in `header_columns`, else
  for example `33 columns; missing: city; extra: region`. Without a listed header it leaves out the extra columns, and with
  `match_columns = 'position'` it is NULL. A ledger from an older version gets the column from `file_ingest_setup()`;
  do that first run while nothing else is loading. Files loaded before have NULL.
- Changing any of these settings doesn't change rows that are already loaded. Use `--full-refresh` to read them again.

<!-- test: query -->
```sql
SELECT layout, count(*) AS files, min(last_modified), max(last_modified)
  FROM file_ingest_ledger WHERE target = 'my_schema.my_model' GROUP BY layout;
```

#### Unusual files

These options work with `header_columns` and with names in the `SELECT` alone.

**Files with lines above the header, or without one.** By default such files are rejected. Two options load them:

<!-- test: model reports -->
```sql
{{ config(
    materialized      = 'file_ingest',
    location          = 's3://my-bucket/reports/',
    file_format       = {'type': 'csv', 'skip_header': 1, 'quote': '"'},
    header_search     = 10,
    headerless_layout = ['id', 'name', 'zip', 'city'],
    on_load_error     = 'skip_row'
) }}
SELECT CAST(s.id AS BIGINT) AS id, s.city AS city FROM {{ external_stage() }} AS s
```

- **`header_search`** is the number of lines from the top that may hold the header. It is used only for files whose header is
  not where `skip_header` says. The first line with at least half of the names the model reads is the header, and the lines above it are skipped.
- **`headerless_layout`** lists the columns of files that have no header. It is used for a file whose first record has exactly that many fields, none of which is the name
  of a column, and at least one of which is empty or starts with a digit. Then the first line is data and is loaded.
  Any other file is rejected as before. The first record alone can't prove the order of the columns, so set this only if you
  know that these files have this layout.
- The ledger's `layout` ends with `header in line 7` or `no header`, and the log says how many files there were.
- Row numbers count from the first data row in both cases. These files are read a second time and go to the exact parser;
  other files are read as before. Compressed files and files over `exact_parser_max_mb` are not searched.
- A column without a name in the header is an unknown column called `''`; to ignore it without a warning, add `''` to
  `header_ignore`.

**Files that mix layouts row by row.** A file put together from several others can have rows of more than one layout below
one header. List those layouts, each with the names in file order:

<!-- test: model merged -->
```sql
{{ config(
    materialized   = 'file_ingest',
    location       = 's3://my-bucket/merged/',
    file_format    = {'type': 'csv', 'skip_header': 1, 'quote': '"'},
    row_layouts    = [['id', 'name', 'zip', 'city'], ['id', 'name', 'region', 'zip', 'city']],
    on_load_error  = 'skip_row'
) }}
SELECT CAST(s.id AS BIGINT) AS id, s.city AS city FROM {{ external_stage() }} AS s
```

| A row | is read by |
|---|---|
| as wide as its file's header | the header |
| of another width that a row layout has | that layout |
| of any other width | nothing: it is rejected, with both widths in `first_error` |

- If the header and a row layout have the same width but other names, the header wins: it comes from the file itself, the
  layout is only a general statement about the feed. Rows of two layouts of equal width can't be told apart, so
  `row_layouts` refuses two of them.
- Names in a row layout that the model doesn't know are ignored, in headers too, without a warning.
- A file whose rows are all as wide as its header is read at the same speed as before. A mixed file goes to the exact parser.
- Files that are not checked (compressed, or over `exact_parser_max_mb`) are rejected if `row_layouts` is set, because
  DuckDB's reader doesn't tell how wide a row is. Without `row_layouts` they are loaded and uneven rows go unnoticed.

**A second header in the middle of a file** is not noticed. If it is a different one of the same width, the rows below it
are still read by the first, and the line itself is loaded unless one of its values fails a cast.

### Settings

Each of these is a model config, or for all models the var `file_ingest_<name>`. The defaults suit a server
with 16 GB of memory or more: on a smaller one lower `batch_max_mb`. "Speed" says what to change on a larger one.

| Setting | Default | Meaning |
|---|---|---|
| `batch_max_mb` | 512 | Size of a batch. A batch is parsed in memory and takes several times this |
| `batch_max_files` | 20000 | Files in a batch |
| `max_batches` | all | Stop after this many batches; the next run continues |
| `read_slices` | the server's `threads`, at least 16 | Files downloaded at once |
| `fast_parser_min_kb` | 100 | Smaller CSV files stay with the exact parser |
| `exact_parser_max_mb` | 1500 | Larger CSV files go to DuckDB's reader in strict mode (parser `large`, see below), with a warning in the log. For JSON the limit is never above 64 |

Other vars: `file_ingest_ledger_schema` and `file_ingest_ledger_table` place the ledger (default: target schema,
`file_ingest_ledger`).

To load only the newest files, for example in CI, set `file_ingest_newest_since` (a date) and `file_ingest_newest_limit`
(files per model, default 100). A project with a rule of its own defines a macro `file_ingest_newest_files()` that
returns `{'since': ..., 'limit': ...}`, or none for no limit.

## Operating it

- **What was loaded or rejected:** one ledger row per file. `first_error` names the row and column, never the value.

<!-- test: query -->
```sql
SELECT target, file_name, rows_loaded, rows_rejected, first_error
  FROM file_ingest_ledger WHERE rows_rejected > 0 ORDER BY loaded_at DESC;
```

- **Load everything again:** `dbt run --full-refresh --select my_model`. It replaces the table with what is in S3 *now*;
  rows from files since deleted are lost.
- **Table copied from another database:** seed the ledger before the first run. The model refuses to run on a table that
  has rows but no ledger, because every file would load twice.
  `dbt run-operation file_ingest_seed --args '{models: [my_model]}'` (without `--args`: every `file_ingest` model).
- **Ledger size:** a run writes one `INSERT` per batch and nothing when there are no new files, so on DuckLake without
  inlining the ledger gains one small data file per load.
- **Two runs of one model at once:** at least one of them fails, with a conflict or because another run loaded meanwhile,
  and loads nothing from that batch. Both can fail. No file is lost or loaded twice; run it again.
- **Files that can't be read:** a file that was listed but not found when it was read, one whose name has a backslash (S3
  only; the server can't open it) and one with quotes that lose rows (see `large` below) get a `reject` row like a file with
  a wrong header, in models that read by position too. A file is recorded as loaded only if a parser read it.
- **A file replaced during a run:** if its size or time differs from the listing when it is read, the run leaves it out,
  says so in the log, and the next run loads it. One gap remains: a CSV file that goes to DuckDB's reader is read twice
  within a batch, and a replacement in the seconds between is not noticed. Its new rows are then loaded under the old
  version's ledger entry, and again by the next run. Write new files under new names to rule this out.
- **Interrupted backlog:** with `skip_row` each batch commits, so a new run continues. `abort` is one transaction.
- **`dbt run --empty`** creates the tables without listing or reading files.

## Differences from COPY INTO

- The ledger doesn't expire (Snowflake forgets loads after 64 days). A file counts as new when its name, size or
  modification time changes; its rows are then added and the old ones stay, as with `COPY INTO`.
- `skip_row` drops a row when any expression fails, including `CAST(x AS VARCHAR(n))` on a longer value.
- **Dates and times:** a cast of file text to `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` or `TIME` reads what Snowflake's
  automatic format reads: ISO, `M/D/YYYY` with or without `H:MM:SS`, `D-MON-YYYY`, and all-digit text as an epoch. As in
  Snowflake, AM/PM is refused in dates and timestamps (the row is rejected) but accepted in `TIME`, and an offset cast
  to `TIMESTAMP` keeps the wall clock. `2024/01/05` is accepted here though Snowflake refuses it. For other formats use
  `strptime`. Recorded Snowflake results: `tests/functional/file_ingest/snowflake_casts.py`.
- **`trim_space`** trims the blanks around unquoted fields and leaves those inside quotes. As in Snowflake, an unquoted
  last field keeps its trailing blanks when the line ends in CRLF. The `large` parser can't tell these
  cases apart and trims every field; the log then says how many rows it trimmed.
- Rows with fewer or more fields than the model uses are accepted; missing fields are NULL.
- Schema changes keep all rows. New columns are NULL in old rows until a full refresh. A type change is applied only if
  every stored value survives it; otherwise the run stops and changes nothing. `sync_all_columns` keeps a removed column
  that holds values unless `drop_removed_columns` is set.
- Lines may end in LF, CRLF, or, on files from old systems, in CR alone. In a file without any LF every CR counts as a line
  end, and one inside quotes becomes an LF (the `large` parser keeps it). If the lines up to the header end in CR and
  others in LF, the file is rejected.
- A model contract is not enforced; the log warns if there is one.
- Zero-byte files are ignored and not recorded.
- For JSON, `null_if` acts on the text columns that the model returns, as in Snowflake.
  The document itself keeps its values. A number or date column whose value is an empty string is not text: the cast
  fails and the row is rejected.

Snowflake's behaviour was not confirmed for these; the defaults are our reading of it:

- `trim_space` trims only the ordinary space, not tabs or no-break spaces.
- With `trim_space`, trailing blanks of the last field are trimmed when the line ends in LF alone.
- A backslash in an unquoted field is plain text unless `escape_unenclosed_field` is set to a backslash.
- Blank lines are skipped and not counted as rejected.
- `replace_invalid_characters` writes one U+FFFD for each broken sequence: a character that was cut off counts once,
  however many of its bytes are left.
- For JSON, `null_if` is applied after the model's expressions, so an expression that returns an empty string gives NULL.

## How files are parsed

DuckDB's CSV reader is fast, but on irregular files (stray quotes, mixed line ends) it can merge or lose rows silently.
So each file is checked first, by one regular expression that must match it from start to end. Regular files go to
DuckDB's reader, the others to an exact parser written in SQL. The ledger's `parser` column says which was used:

| `parser` | Used for |
|---|---|
| `fast`, `fast_trim` | Regular CSV files: DuckDB's reader |
| `exact` | Irregular CSV files, files that are not valid UTF-8, and files under `fast_parser_min_kb` |
| `large` | CSV files over `exact_parser_max_mb` and compressed ones: DuckDB's reader in strict mode, with its rejected rows counted; see below. Each batch that has such files logs a warning |
| `json_lines` | JSON whose first line is a document. If other lines are not, documents that span lines are put together: each must begin on a line starting with `{` or `[` and end on a line with only the closing one. Lines that still are not JSON are rejected one by one |
| `json_document` | One document over several lines |
| `json_stream` | Any other JSON, and JSON files over 64 MB: DuckDB's reader, which fails the model on malformed JSON |

**The `large` parser** reads a file that the server can't check first. DuckDB's reader drops the rest of a file without an
error when a quote is opened and never closed. So the file is read a second time, as plain lines, and each line that is not
blank must be part of a loaded or a rejected row. If lines are missing, or the last record is not whole, the whole
file is rejected with the reason, or the run fails with `on_load_error: abort`. Uncompressed and smaller than
`exact_parser_max_mb`, the same file loads all its rows but the bad one. Two differences from the other parsers remain:
rows that are not as wide as their header go unnoticed, and a file that mixes LF, CRLF or bare CR line ends fails the
model, also with `skip_row`. A model without a `quote` in its `file_format` has nothing to check; its files are read once.

`fast` and `exact` read a regular file the same way; the tests compare them on thousands of random files.

## Speed

The time goes to three things: requests (many small files), CPU (parsing and casting) and memory (a batch that does not
fit spills to disk).

**Server settings.** A download occupies a thread while it waits, so a server with one thread per core reads small files
slowly. For a large load, raise both of these. They are global, so set them back afterwards, or use a server that only
loads files:

<!-- test: settings -->
```sql
SET GLOBAL threads = 64;
SET GLOBAL http_client_pool_capacity = 512;
```

`threads` alone barely helps. 64 is enough for files over 1 MB; 128 is better for many tiny ones. `file_ingest` does not
change them: they affect every session, and a run that is killed could not put them back.

Measured 2026-12-23, files in another AWS region than the server, loading into DuckLake. "Alone" is one model at a time
and leaves out the listing; "together" is six models with `dbt --threads 6`, everything included.

| Server | `threads` / pool | `batch_max_mb` | Large CSV | JSON | Wide CSV (104 columns) | Together |
|---|---|---|---|---|---|---|
| 4 vCPU, 16.7 GiB for DuckDB | 64 / 512 | 512 | 67 MB/s | 70 MB/s | 45 MB/s | about 118 MB/s (3 models, no listing) |
| 16 vCPU, 71.7 GiB | 30 / 60 | 512 | 111 MB/s | 88 MB/s | 57 MB/s | |
| 16 vCPU, 71.7 GiB | 128 / 512 | 1500 | 175 MB/s | 196 MB/s | 162 MB/s | |
| 16 vCPU, 71.7 GiB | 256 / 1024 | 1500 | | | | 311 MB/s |

Files of about 20 KB take 1.8 ms each with 30 / 60 and about 1.2 ms with 256 / 1024. Almost all of that is waiting for S3.

**Batch size and memory.** A larger batch has less overhead per file, but every model running at the same time holds one.
On the 16.7 GiB server 2000 MB batches were slower than 1000 MB ones because they spilled. On the 71.7 GiB server six models with 1500 MB batches did not spill.

**Large files.** A CSV file is checked whole, so it has to fit in memory: about 3.5 times its size if it is regular, up to 9
times if it needs the exact parser. If a very large file runs out of memory, the model fails and loads nothing of that
batch; use a larger server, or lower `exact_parser_max_mb` and accept what the `large` parser does. The check made
files of 150 to 450 MB about 10% slower; the exact parser takes about 2.5 times as long as DuckDB's reader. The `large`
parser reads its files twice: 160 MB of text, half of it compressed, took 1.7 s instead of 1.2 s from a local disk.

**Killed clients.** A session whose client was killed keeps its temp tables until the server closes it. Give the server a
session idle timeout (`HARDCHARGER_SESSION_IDLE_TIMEOUT`), or a few killed runs can fill its memory.

A pattern that starts with literal text narrows the listing by itself. One that starts with `.*` lists the whole folder,
on every run: for a large one, set `list_glob`. The listing returns 1,000 keys per request, one after another.

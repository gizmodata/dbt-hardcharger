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

> **A file that is replaced after it was loaded is loaded again, and the rows of its old version stay in the table**, as
> with Snowflake's `COPY INTO`. A file counts as new when its name, size or modification time differs. If your sender
> replaces files, choose the rows downstream, or run the model with `--full-refresh`, which loads only what is in storage
> now. The log of each run says how many files were loaded again, with one example. A table whose ledger was
> seeded should have a `metadata_file_last_modified` column for this: see [Operating it](#operating-it).

For example, the newest row of each key:

<!-- test: model orders_current -->
```sql
SELECT *
  FROM {{ ref('orders') }}
QUALIFY row_number() OVER (PARTITION BY order_id
                           ORDER BY file_last_modified DESC, file_name DESC, file_row_number DESC) = 1
```

If a new version of a file can also lack rows of the old one, keep the last version of each file instead:
`QUALIFY file_last_modified = max(file_last_modified) OVER (PARTITION BY file_name)`.

The fields of a CSV file are text. They are called by their names in the file's header, or `c1`, `c2`, … by position; see
[Which column is which](#which-column-is-which). A JSON document is `c1`; read it with `s.c1 ->> '$.path'`. The model must
be a single `SELECT` of expressions over the stage: no join, `WHERE`, `GROUP BY` or `DISTINCT`, and no subquery with
`on_load_error = 'skip_row'`. Each item must make one value from one row and name the columns it reads, so `*`,
`COLUMNS(...)`, `unnest`, a whole row (`s`), `#1`, and aggregate and window functions are refused. Do those in the next
model.

Metadata columns: `metadata_filename` (key without the bucket), `metadata_file_row_number` (first data row = 1),
`metadata_file_last_modified` (UTC), `metadata_file_content_key`, `metadata_start_scan_time`. DuckDB does not expose the
ETag, so `metadata_file_content_key` is computed from the listing and its values differ from Snowflake's.

| Config | Default | Meaning |
|---|---|---|
| `location` | required | Folder. A missing final `/` is added. It is a name, not a pattern: `[`, `*` and `?` are only characters |
| `file_pattern` | all files | RE2 regex that must match the whole path below `location` |
| `list_glob` | from the pattern | Glob below `location` that limits the listing, e.g. `'2026/**'`. Here `[`, `*` and `?` are special; write `[[]`, `[*]` and `[?]` for the characters |
| `file_format` | csv | `type`, `delimiter`, `skip_header`, `quote`, `null_if`, `trim_space`, `encoding`, `replace_invalid_characters`, `escape_unenclosed_field`. An unknown key is an error |
| `on_load_error` | `abort` | `abort`: any bad row fails the model and nothing is loaded. `skip_row`: bad rows are counted and left out |
| `on_schema_change_mode` | `append_new_columns` | or `sync_all_columns`; see below |
| `drop_removed_columns` | false | With `sync_all_columns`, drop removed columns that still hold values |
| `match_columns` | `name` | For files with a header: `name`, or `position` to read `cN` as the Nth field whatever the header says; see below |
| `header_aliases` | none | Other names of columns that the `SELECT` reads by name: `{'zip': ['postal_code']}` |
| `header_columns` | none | The whole header, in order, which gives `c1`, `c2`, … their names; see below |
| `header_ignore` | none | Names of columns you know about and don't want |
| `header_repeats` | none | Names of columns that a file may have more than once, if every copy has the same value; see below |
| `row_layouts` | none | The layouts of rows that are not as wide as their file's header; see below |
| `header_search` | 0 | Look for the header in this many lines from the top, if it is not where `skip_header` says; see below |
| `headerless_layout` | none | The columns of files that have no header; see below |
| `on_header_mismatch` | `reject` | With `header_columns`: `reject` leaves out a file whose header can't be matched with certainty, `position` reads it by position |
| `ci_mode_enabled` | true | Obey the newest-files limit below |

### Which column is which

If a sender adds a column in the middle of a file, every later column moves. A model that reads the fifth field then
loads the wrong values without an error. So a file with a header (`skip_header` of 1 or more: the line in which the
header is) is read by name, and by position only if the model says so. There are three ways to write a model:

| | In the `SELECT` | Config |
|---|---|---|
| **By name** | `s."Order ID"`, `s.status` | nothing, or `header_aliases` |
| **By name, with the header listed** | `s.c5`, `s.status`, or both | `header_columns` |
| **By position** | `s.c5` | `match_columns = 'position'` |

A model that has a header, reads `cN` and says neither is refused with an error that names these ways. Files without a
header have only positions, so `cN` needs no setting there, but the model has to say so: `skip_header: 0`. A CSV model
that reads `cN` with neither `skip_header` nor `match_columns = 'position'` is refused.

Names are compared without case, and any run of blanks, tabs and line breaks counts as one blank, or as nothing at the
ends of a name. Blanks are also the no-break space and the like. If two names of a file become equal that way, they are a repeated name. Write a name in double quotes if it isn't a plain SQL name. With
the stage's alias (`s.status`) a name always means the column of the file. A name without it can also be an alias defined
earlier in the same `SELECT`. As in SQL the column wins, if `header_columns` has that name. Without `header_columns`
nobody knows whether the files have such a column, so the model is refused, unless the alias is that same column or
`match_columns = 'position'` is set: write `s.status`, or repeat the expression that the alias stands for. `c1`, `c2`, … and the metadata columns are
reserved: to read a column that is really called `c7`, use `header_columns`.

#### Where the data starts

`skip_header` counts lines of the file, ended by LF or CRLF, blank ones included. What it means depends on how the
columns are matched:

- **By name**, it is the number of the line in which the header begins: 1 if there is nothing above it. The header is one
  CSV record. If names in quotes have line breaks, it goes on over several lines, as many as it needs in each file, and the
  data starts at the next record. For a header of one line this is the number of lines to skip.
- **By position**, exactly that many lines are skipped. If they end inside a record (a name in quotes goes on in the next
  line), or a record of several lines and others after it would be skipped, the file is rejected: that is what a header of
  several lines looks like, and no fixed number is right for such files. Read them by name.

The lines above that are only text. A quote that one of them opens and doesn't close does not reach into the data, and
their width doesn't matter. One exception: if such a quote is closed further down so that the lines between look like one
record, the file is rejected, unless the columns are matched by name and the header is a regular line. A CR
that doesn't end its line rejects the file too, because then it is not certain which lines to skip.

<!-- test: model deliveries -->
```sql
{{ config(
    materialized   = 'file_ingest',
    location       = 's3://my-bucket/deliveries/',
    file_format    = {'type': 'csv', 'delimiter': '\t', 'skip_header': 1, 'quote': '"'},
    on_load_error  = 'skip_row'
) }}
SELECT CAST(s.id AS BIGINT) AS id
     , s."order to delivery working days" AS days_to_delivery
  FROM {{ external_stage() }} AS s
```

`metadata_file_row_number` counts records from the first one below the header, however many lines the header or a
record has. Blank lines are not counted. A compressed file, or one over `exact_parser_max_mb`, with a header of several lines or an
open quote above the data, or with a backslash in it if `escape_unenclosed_field` is set, is made into text first, from the list of its lines, and read by the exact parser. Its line breaks inside values are
then LF; a CRLF can become two. The log warns if there are any. It is rejected if its text is over
`exact_parser_max_mb` (and 256 MB), if lines in its data are not valid UTF-8, or if some lines end in CR alone.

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
| has a name twice | **not**, unless it is in `header_repeats`; see below | warning |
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
| has a name more or less often than the list (two aliases of one column count as twice) | **not**, unless it is in `header_repeats`; see below | warning |
| isn't recognised as this feed's (see below), or can't be parsed | **not**, unless `header_search` or `headerless_layout` fits: it is another kind of file or has no header | warning, without showing the line, which may be data |

- **Is it this feed's header?** Yes, if it has at least half of the names the model reads. Or, seen from the file, if the
  list explains it: at least five of its names are in `header_columns`, at most one in ten of them is unknown
  (`header_ignore` counts as known), and the model reads at least one. So a file that has only a third of the columns the
  model reads, but nothing that isn't in the list, loads with NULL in the others. A line of data has no such names. Five,
  because names like `id`, `name` and `date` are in many feeds; one in ten, because a sender may have added a column, but
  a file with many unknown ones is another feed that shares some names. Without `header_columns` nobody knows the feed's
  other names, so half of the names the model reads are needed.
- Only columns the model reads can cause a rejection. "The same place" means between the same neighbours; if those are in
  another order, anywhere in the file. A column that was renamed *and* moved looks like one missing and one unknown
  column: it becomes NULL, and the log names both.
- A name that the list has twice, and the file too, is matched in order.
- A NUL byte in the header, or a CR that does not end its line, rejects the file here too.

For both ways by name:

- **Rejected files** get a ledger row with `event = 'reject'` and the reason in `first_error`. They don't count as loaded:
  every run tries them again, so they load by themselves once the configuration fits. With `on_load_error: abort` the
  run fails instead.
- **The log** describes the first five header layouts of a run in full, then says in one line how many more there were, in
  how many files, which extra columns they have, and which columns that the model reads some of them lack. For rejected files it gives the five most frequent reasons of each
  batch and the number of others. The ledger has the layout or the reason of every file.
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
  not where `skip_header` says, or has less than half of the names the model reads there. The first line with at least half of
  them is the header. If no line has that many, it is the line with the most known names of those that `header_columns`
  explains, as above. The lines above the header are skipped. If one of
  those lines could be data (most of its cells are filled, with different texts or with a number), the file is rejected:
  it may be put together from a file without a header and one with it. If they only look like rows of a small table (a few
  cells, one of them a number), they are skipped with a warning. The file is also rejected if a line below the header, within
  `header_search`, looks like a header too: it has as many known names, or half of those the model reads and little else. One of
  the two may be a list of columns, and a guess could read the wrong ones. If it is the same header
  once more, the file loads and that line is read as a row. A line with a number in it is taken for a
  row, but one made of column names alone, as in a table that describes columns, is not: don't set `header_search` for such
  files. To see that, every file is read a second time
  if `header_search` is set, so set it only for feeds that need it. The header may have several lines, but must end
  within the first 1000.
- **`headerless_layout`** lists the columns of files that have no header. It is used for a file whose first record has exactly that many fields, none of which is the name
  of a column, and at least one of which is empty or starts with a digit. Then the first line is data and is loaded.
  Any other file is rejected as before. The first record alone can't prove the order of the columns, so set this only if you
  know that these files have this layout.
- The ledger's `layout` ends with `header in line 7` or `no header`, and the log says how many files there were.
- Row numbers count from the first data row in both cases. These files are read a second time and go to the exact parser;
  other files are read as before. Compressed files and files over `exact_parser_max_mb` are not searched; with
  `header_search` they need half of the names in the line that `skip_header` says.
- A column without a name in the header is an unknown column called `''`; to ignore it without a warning, add `''` to
  `header_ignore`.

**Files that repeat a column.** If some files of a feed have a column once and others have it twice, name it in
`header_repeats`:

<!-- test: model invoices -->
```sql
{{ config(
    materialized   = 'file_ingest',
    location       = 's3://my-bucket/invoices/',
    file_format    = {'type': 'csv', 'skip_header': 1, 'quote': '"'},
    header_columns = ['id', 'total', 'total date', 'tax', 'tax date'],
    header_repeats = ['total', 'total date'],
    on_load_error  = 'skip_row'
) }}
SELECT CAST(s.id AS BIGINT) AS id
     , CAST(s.total AS DECIMAL(12, 2)) AS total
     , CAST(s.c3 AS VARCHAR) AS total_date
  FROM {{ external_stage() }} AS s
```

- A file may have these columns once or any number of times, wherever they are. The model reads the first copy. If a
  file has none, the rules for a missing column apply.
- Every row is checked: all copies must have the same value after `trim_space` and `null_if`, before any cast. `5` and
  `5.0` differ, and so do a value and NULL. If they differ, the row is rejected and `first_error` names the column, not
  the values; with `on_load_error: abort` the run fails. A row too short to have all copies is rejected too, unless the
  first one is NULL.
- Only columns that the model reads are checked. All parsers can do it, also for compressed files.
- An alias of the column counts as a copy. If `header_columns` has the name twice, both numbers read the first copy.
- The ledger's `layout` says `repeated: total, total date`. Names that are not in `header_repeats` are treated as before.
- For a missing column, "the same place" is looked for next to every copy of its neighbours.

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
| `max_batches` | all | Stop after this many batches; the next run continues. Files that were rejected before come last, so they don't keep new ones waiting, and of those the ones first that were not tried for longest. For that, each try of a rejected file adds a ledger row |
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
  has rows that no `load` or `seed` row of the ledger explains, because every file would load twice.
  `dbt run-operation file_ingest_seed --args '{models: [my_model]}'` (without `--args`: every `file_ingest` model)
  takes the names from the column that the model fills with `metadata_filename`. They must start with the
  path of the `location`, without the bucket; if they don't, it stops and marks nothing. The log says how many of the files that are
  there now it marked. Have a column with `metadata_file_last_modified` in the model and the table before you seed. Without
  it nobody knows which version of a file the table holds: the files are marked in the version that is there when you seed, with a
  warning. One that is replaced after that is loaded again; one that was replaced before, but after its rows were copied, is not. A
  file that isn't in storage when you seed counts as loaded, whatever its version, if it comes back.
- **Ledger size:** a run writes one `INSERT` per batch and nothing when there are no new files, so on DuckLake without
  inlining the ledger gains one small data file per load.
- **Two runs of one model at once:** at least one of them fails, with a conflict or because another run loaded meanwhile,
  and loads nothing from that batch. Both can fail. No file is lost or loaded twice, also if one of them is a
  `--full-refresh`; run it again.
- **Files that can't be read:** a file that was listed but not found when it was read, one whose name has a backslash, or
  a question mark if it is compressed (object storage only; the server can't open or unpack it), a damaged compressed file or one
  the server can't unpack (`.bz2`), a compressed file whose name doesn't end in `.gz` or `.zst` (small letters), an Excel
  workbook, UTF-16, a record of more than 32 MB in a compressed, large or regular CSV file (128 MB in JSON), malformed JSON that the exact parser can't split, a compressed or very large
  file with mixed line ends, and any file whose records don't add up (see [How files are parsed](#how-files-are-parsed))
  get a `reject` row like a file with a wrong header, in models that read by position too. With `skip_row` the other
  files load. An error of the storage or the server still fails the run: it says nothing about the file.
- **A file replaced during a run:** after the last read of a batch, size and time of its files are compared with the
  listing. A file that changed is left out, the log says so, and the next run loads it. This costs one request per file, or a
  second listing in a batch of more than 1000 files. Only a file replaced by one of the same size within the same
  second goes unnoticed.
- **Compressed files that are damaged:** what is checked is that the file is complete. For `.zst`, whose reader takes the
  end of a cut-off file for the end of its data, `file_ingest` follows the blocks to the last one itself. This takes one to
  three times as long as loading the file, and memory: a file of 130 MB took 10 seconds instead of 5, and one of 1 GB took 36 instead
  of 9 and 10 GB of memory instead of 6.5. A `.zst` file made of several frames that was cut exactly between two of them is a
  complete file, so nothing shows that the rest is missing. For `.gz`, the length of the text is compared with the one at the end of the file. **Not** checked are the
  checksums inside the files: the server doesn't do it and SQL can't. So a bit that flipped in storage goes unnoticed if
  the text keeps its length (`.gz`) or the file still unpacks (`.zst`). It can change a value or, at a line end, make two
  rows into one. Object stores have checksums of their own against that.
  - **Compressed files over 1 GB are read without this check**, because it needs the whole file as one value. The log warns
    each time. So a `.zst` file of that size that was cut short loads as far as it goes. Send such files in parts.
  - The length of a `.gz` file is not compared if it has a line of 10,000 bytes or more that isn't valid UTF-8. A file that was
    cut short is still noticed.
  - A sound `.gz` or `.zst` file can be rejected too: the server doesn't read every kind (`.gz` with a checksum of its header
    or with zero bytes after its end, `.zst` with a very large window), and in a `.gz` file a text with the bytes 1F 1E
    in a row looks too short. The reason then says that the file is damaged *or* that the server can't read it. Send it as
    a plain file, or compress it in another way.
  - In rare cases the server reads a damaged `.gz` differently each time. Then the search for the file that can't be read
    doesn't find it, and the model fails also with `skip_row`. Run it again, or remove the file.
- **Errors with `on_load_error: abort`** are those of the server, and its message for a failed cast shows the value
  (`Could not convert string 'x' to INT64`), as with any other model. `skip_row` never shows values.
- **Killed runs:** if dbt is killed during a run with `abort` on a DuckDB table, its transaction stays open on the server
  until the session ends, and until then new runs fail with a write-write conflict. Nothing is lost or loaded twice. Give
  the server a session idle timeout; see [Speed](#speed).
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
  end, and one inside quotes becomes an LF (the `large` parser keeps it). In a file with LF, a CR alone outside quotes
  may be a line end or a part of a value, so the records on both sides of it are rejected, or the whole file if the CR is
  above the data.
- A model contract is not enforced; the log warns if there is one.
- Zero-byte files are ignored and not recorded.
- For JSON, `null_if` acts on the text columns that the model returns, as in Snowflake.
  The document itself keeps its values. A number or date column whose value is an empty string is not text: the cast
  fails and the row is rejected.

Snowflake's behaviour was not confirmed for these; the defaults are our reading of it:

- `trim_space` trims only the ordinary space, not tabs or no-break spaces.
- With `trim_space`, trailing blanks of the last field are trimmed when the line ends in LF alone.
- A backslash in an unquoted field is plain text unless `escape_unenclosed_field` is set to a backslash.
- Blank lines are skipped and not counted as rejected. A line that has only blanks is a row: its first column is those
  blanks, or NULL with `trim_space`.
- `replace_invalid_characters` writes one U+FFFD for each broken sequence: a character that was cut off counts once,
  however many of its bytes are left.
- For JSON, `null_if` is applied after the model's expressions, so an expression that returns an empty string gives NULL.

- With `escape_unenclosed_field`, an unquoted last field that ends in a single `\` before CRLF loads from a plain file. In a
  `.gz` or `.zst` file the row is rejected.

## How files are parsed

DuckDB's CSV reader is fast, but on irregular files (stray quotes, mixed line ends) it can merge or lose rows silently.
So each file is checked first, by one regular expression that must match it from start to end. Regular files go to
DuckDB's reader, the others to an exact parser written in SQL. The ledger's `parser` column says which was used:

| `parser` | Used for |
|---|---|
| `fast`, `fast_trim` | Regular CSV files: DuckDB's reader |
| `exact` | Irregular CSV files, files that are not valid UTF-8, and files under `fast_parser_min_kb` |
| `large` | CSV files over `exact_parser_max_mb` and compressed ones: DuckDB's reader in strict mode, with its rejected rows counted; see below. Each batch that has such files logs a warning |
| `json_lines` | JSON whose first line is a document. If other lines are not, documents that span lines are put together: each must begin on a line starting with `{` or `[` and end on a line with only the closing one. Lines that still are not JSON are rejected one by one, so two documents on one line are, and one that has a `}` alone on a line in its middle |
| `json_document` | One document over several lines |
| `json_stream` | Any other JSON, compressed JSON, and JSON files over 64 MB: DuckDB's reader, which gives up on a file with malformed JSON. With `skip_row` only that file is rejected |

**Every record is accounted for.** Whatever read a file, one check follows: the number of records in it must be the number
of rows loaded plus the number rejected. The records are counted from the text of the file, not by the reader that made
the rows. If the two differ, or nobody could count, the whole file is rejected with the reason, or the run fails with
`on_load_error: abort`. So an oddity of a parser that nobody has thought of leaves out a file instead of losing rows.
DuckDB's reader never skips lines for `file_ingest`: its `skip` option can drop rows after a byte order mark or an open
quote. It reads the lines above the data too, and they are taken out afterwards.

**The `large` parser** reads a file that the server can't check first. DuckDB's reader drops the rest of a file without an
error when a quote is opened and never closed. So the file is read a second time, as plain lines, to count its records
and to see whether the last one is whole. A file with irregular quotes is rejected as a whole; uncompressed and smaller
than `exact_parser_max_mb`, the same file loads all its rows but the bad one. Differences from the other parsers:

- Rows that are not as wide as their header go unnoticed, also a line of blanks only.
- `replace_invalid_characters` has no effect: a row that is not valid UTF-8 is rejected (in JSON the file).
- `encoding: 'iso-8859-1'` is strict: a file with bytes from 0x80 to 0x9F, which is really Windows-1252, is rejected.
- A file that mixes LF, CRLF or bare CR line ends is rejected as a whole.
- A quote after one blank opens a quoted value: ` "a"` is read as `a`, also without `trim_space`, where the exact parser
  keeps the blank and the quotes. With `trim_space`, a file with a quote after several blanks is rejected.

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
files of 150 to 450 MB about 10% slower; the exact parser takes about 2.5 times as long as DuckDB's reader. Counting the
records of a checked file takes about 20% of the loading time from a local disk (154 MB in 1.0 s instead of 0.8 s), and
less from S3, where the download takes most of it. The `large` parser reads its files twice, and so does the count for compressed or very large
JSON: 154 MB of CSV, half of it compressed, took 1.8 s instead of 1.2 s from a local disk.

**Killed clients.** A session whose client was killed keeps its temp tables until the server closes it. Give the server a
session idle timeout (`HARDCHARGER_SESSION_IDLE_TIMEOUT`), or a few killed runs can fill its memory.

A pattern that starts with literal text narrows the listing by itself. One that starts with `.*` lists the whole folder,
on every run: for a large one, set `list_glob`. The listing returns 1,000 keys per request, one after another.

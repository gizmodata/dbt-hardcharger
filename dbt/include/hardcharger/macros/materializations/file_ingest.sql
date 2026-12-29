{# =====================================================================
   file_ingest: load new files from object storage into a table, once each.

   The Hardcharger (DuckDB) counterpart of Snowflake's CREATE STAGE + COPY INTO.
   Usage, options and the differences from COPY INTO: docs/file-ingest.md.

   One run:
     1. list the files (name, size, last_modified) and keep those the ledger has not recorded;
     2. split them into batches, oldest first;
     3. per batch: parse into temp tables of text columns, run the model's SELECT over them with
        every expression guarded, then insert the good rows and the ledger rows in ONE transaction.

   Macros a project calls: external_stage, file_ingest_setup, file_ingest_seed, file_ingest_ledger; one it
   may define itself: file_ingest_newest_files. The others, _fi_*, are internal.
   ===================================================================== #}

{# The table a model selects FROM. The materialization puts the parsed files in its place. #}
{% macro external_stage(path='') -%}
  {%- if path -%}{{ exceptions.raise_compiler_error("external_stage(): sub-paths are not supported; put the path in the model's location") }}{%- endif -%}
  __file_ingest_stage__
{%- endmacro %}

{% macro _fi_str(value) -%}{{ return("'" ~ (value | string | replace("'", "''")) ~ "'") }}{%- endmacro %}

{# A file's name (an SQL expression) for DuckDB's readers, which take every name for a glob pattern: in a name,
   [ * and ? are only characters. Nothing escapes a backslash on S3, so such files are refused (see the plan). #}
{% macro _fi_open(url) -%}{{ return("regexp_replace(" ~ url ~ ", '([\\[*?])', '[\\1]', 'g')") }}{%- endmacro %}

{# ---------------------------------------------------------------- settings -------------- #}

{# Every tuning setting and its default, in one place. A model's config wins over the project's var
   file_ingest_<name>. The defaults suit a server with 16 GB of memory or more; docs/file-ingest.md says
   what to change on others and which server settings go with them.
     batch_max_mb, batch_max_files   size of a batch, whose data is held in memory
     max_batches                     stop after this many (none: load everything)
     fast_parser_min_kb              smaller files stay with the exact parser, as DuckDB's reader costs a
                                     few ms per file whatever its size
     exact_parser_max_mb             larger CSV files are not read whole and so not checked: DuckDB's strict
                                     reader takes them, and the log says so (JSON: 64 at most)
     read_slices                     files downloaded at once (none: the server's threads, at least 16) #}
{% macro _fi_settings() -%}
  {%- set defaults = {'batch_max_mb': 512, 'batch_max_files': 20000, 'max_batches': none,
                      'fast_parser_min_kb': 100, 'exact_parser_max_mb': 1500, 'read_slices': none} -%}
  {%- set settings = {} -%}
  {%- for name, default in defaults.items() -%}
    {%- set value = config.get(name, default=var('file_ingest_' ~ name, default)) -%}
    {%- do settings.update({name: value | int if value is not none else none}) -%}
  {%- endfor -%}
  {{ return(settings) }}
{%- endmacro %}

{# Limit a run to the newest files, for example in CI: {'since': timestamp text, 'limit': number of files},
   or none. A project whose rule is not these two vars defines a macro of this name that returns the
   same: dbt then uses the project's, as with generate_schema_name. #}
{% macro file_ingest_newest_files() -%}
  {%- set since = var('file_ingest_newest_since', none) -%}
  {{ return({'since': since, 'limit': var('file_ingest_newest_limit', 100)} if since else none) }}
{%- endmacro %}

{# ---------------------------------------------------------------- ledger ---------------- #}

{% macro file_ingest_ledger(database=none) -%}
  {{ return(api.Relation.create(
       database=database or target.database,
       schema=var('file_ingest_ledger_schema', target.schema),
       identifier=var('file_ingest_ledger_table', 'file_ingest_ledger'),
       type='table')) }}
{%- endmacro %}

{# Create the ledger. Call it from on-run-start: models run on several threads, and concurrent
   CREATE TABLE IF NOT EXISTS statements conflict (DuckLake: nearly always; DuckDB: sometimes).

   The ledger is append-only and has no key, because concurrent appends never conflict on either
   catalog while concurrent updates and deletes of one DuckLake table do. Rows belong to a generation of
   their target; a full refresh begins a new one, and only rows of the latest count. #}
{% macro file_ingest_setup(database=none, add_layout=true) -%}
  {%- if execute -%}
    {%- set ledger = file_ingest_ledger(database=database) -%}
    {%- set found = run_query("select 1 from system.information_schema.tables where lower(table_catalog) = lower(" ~ _fi_str(ledger.database)
          ~ ") and lower(table_schema) = lower(" ~ _fi_str(ledger.schema) ~ ") and lower(table_name) = lower(" ~ _fi_str(ledger.identifier) ~ ")") -%}
    {%- if found | length == 0 -%}
      {%- do run_query("create schema if not exists " ~ ledger.without_identifier()) -%}
      {%- do run_query("create table if not exists " ~ ledger ~ " (
            target varchar, generation varchar, event varchar, file_name varchar, last_modified timestamp,
            file_size bigint, rows_loaded bigint, rows_rejected bigint, first_error varchar, parser varchar,
            loaded_at timestamp, invocation_id varchar, layout varchar)") -%}
    {%- elif add_layout and not _fi_ledger_has_layout(ledger) -%}
      {%- do run_query("alter table " ~ ledger ~ " add column layout varchar") -%}
    {%- endif -%}
  {%- endif -%}
{%- endmacro %}

{# A ledger made by an older version has no layout column until file_ingest_setup adds it. #}
{% macro _fi_ledger_has_layout(ledger) -%}
  {{ return(run_query("select 1 from system.information_schema.columns where lower(table_catalog) = lower(" ~ _fi_str(ledger.database) ~ ") and lower(table_schema) = lower("
       ~ _fi_str(ledger.schema) ~ ") and lower(table_name) = lower(" ~ _fi_str(ledger.identifier) ~ ") and lower(column_name) = 'layout'").rows | length > 0) }}
{%- endmacro %}

{% macro _fi_target_key(relation) -%}{{ return((relation.schema ~ '.' ~ relation.identifier) | lower) }}{%- endmacro %}

{# The generation a target is on: that of its newest ledger row. A full refresh begins a new one, so
   files recorded under older generations count as not loaded. Returns {id, files, rows}; id is none when
   the ledger has nothing for this target; rows is how many rows its files gave.

   Every INSERT can become a small data file (DuckLake without inlining), so the ledger is written only
   when there is something to say: one INSERT per batch, holding its file rows. A 'start' row is
   needed only when a target is emptied and no file is loaded into it. #}
{% macro _fi_generation(ledger, target_key) -%}
  {%- set r = run_query("select generation, count(*) filter (event <> 'start'), coalesce(sum(rows_loaded) filter (event in ('load', 'seed')), 0) from " ~ ledger ~ " where target = " ~ _fi_str(target_key)
        ~ " group by generation order by max(loaded_at) desc limit 1").rows -%}
  {{ return({'id': r[0][0], 'files': r[0][1] | int, 'rows': r[0][2] | int} if r | length else {'id': none, 'files': 0, 'rows': 0}) }}
{%- endmacro %}

{# loaded_at of the first row of a new generation: later than every row the target has. now() is when the
   transaction began, and an overlapping run can have committed newer rows under the old generation. The
   transaction that writes this row sees those, or conflicts with them because it replaces the table. #}
{% macro _fi_new_stamp(ledger, target_key) -%}
  {{ return("(select greatest(now() at time zone 'UTC', max(loaded_at) + interval 1 microsecond) from " ~ ledger ~ " where target = " ~ _fi_str(target_key) ~ ")") }}
{%- endmacro %}

{% macro _fi_start_row_sql(ledger, target_key, generation) -%}
  insert into {{ ledger }} by name select {{ _fi_str(target_key) }} as target, {{ _fi_str(generation) }} as generation,
    'start' as event, {{ _fi_new_stamp(ledger, target_key) }} as loaded_at, {{ _fi_str(invocation_id) }} as invocation_id
{%- endmacro %}

{# Make two runs that load the same target at the same time conflict, so that one of them fails: two
   overlapping transactions can't see each other's ledger rows, and plain appends never conflict.
   Setting the table's comment to what it already is changes the table's definition, which conflicts
   with the same statement elsewhere, and writes no data file. #}
{% macro _fi_lock_sql(relation) -%}
  {%- set r = run_query("select comment from duckdb_tables() where lower(database_name) = lower(" ~ _fi_str(relation.database) ~ ") and lower(schema_name) = lower("
        ~ _fi_str(relation.schema) ~ ") and lower(table_name) = lower(" ~ _fi_str(relation.identifier) ~ ")").rows -%}
  comment on table {{ relation }} is {{ _fi_str(r[0][0]) if r | length and r[0][0] is not none else 'null' }}
{%- endmacro %}

{# Mark the files already present in a target as loaded, for a table whose history was copied from
   another database:
     dbt run-operation file_ingest_seed                              (every file_ingest model)
     dbt run-operation file_ingest_seed --args '{models: [my_model]}'
   A target whose rows the ledger already explains is skipped unless force is true. The file name and
   last-modified columns are found in the model's SQL (metadata_filename AS x); pass
   file_name_column / last_modified_column to override. Names that no file can have are refused: marking
   them would do nothing, and the next run would load every file a second time. #}
{% macro file_ingest_seed(models=none, file_name_column=none, last_modified_column=none, force=false) -%}
  {%- if execute -%}
    {%- set wanted = [models] if models is string else models -%}
    {%- for node in graph.nodes.values() if node.resource_type == 'model' and node.config.materialized == 'file_ingest'
           and (wanted is none or node.name in wanted) -%}
      {%- do file_ingest_setup(database=node.database) -%}
      {%- set ledger = file_ingest_ledger(database=node.database) -%}
      {%- set relation = api.Relation.create(database=node.database, schema=node.schema, identifier=node.alias, type='table') -%}
      {%- set key = _fi_target_key(relation) -%}
      {%- set types = {} -%}
      {%- for c in adapter.get_columns_in_relation(relation) -%}{%- do types.update({c.name | lower: c.dtype}) -%}{%- endfor -%}
      {%- set code = node.raw_code | lower -%}
      {%- set f = modules.re.search('metadata_filename\\s+as\\s+"?(\\w+)', code) -%}
      {%- set m = modules.re.search('metadata_file_last_modified\\s+as\\s+"?(\\w+)', code) -%}
      {%- set file_col = (file_name_column or (f.group(1) if f else '')) | lower -%}
      {%- set mod_col = (last_modified_column or (m.group(1) if m else 'file_last_modified')) | lower -%}
      {%- if types | length == 0 -%}
        {{ log("file_ingest_seed: " ~ relation ~ " does not exist, skipped", info=True) }}
      {%- elif _fi_generation(ledger, key)['rows'] and not force -%}
        {{ log("file_ingest_seed: " ~ relation ~ " already has a ledger, skipped", info=True) }}
      {%- elif not file_col -%}
        {{ exceptions.raise_compiler_error("file_ingest_seed: " ~ node.name ~ " has no column that is just metadata_filename. Pass file_name_column, a column of " ~ relation ~ " with the names as metadata_filename gives them (the whole path, without the bucket)") }}
      {%- elif file_col not in types -%}
        {{ exceptions.raise_compiler_error("file_ingest_seed: " ~ relation ~ " has no column " ~ file_col ~ "; pass file_name_column") }}
      {%- else -%}
        {%- set gen = invocation_id ~ ':' ~ key -%}
        {%- set location = node.config.location if node.config.location.endswith('/') else node.config.location ~ '/' -%}
        {%- set folder = modules.re.sub('^[a-z0-9]+://[^/]+/', '', location) -%}
        {%- set strange = run_query("select count(distinct x), any_value(x) from (select " ~ adapter.quote(file_col) ~ "::varchar as x from " ~ relation ~ ") where not starts_with(x, " ~ _fi_str(folder) ~ ")").rows[0] -%}
        {%- if strange[0] | int -%}
          {{ exceptions.raise_compiler_error("file_ingest_seed: " ~ relation ~ ": " ~ strange[0] ~ " file name(s) in " ~ file_col ~ " are not below " ~ folder ~ ", for example " ~ _fi_shown(strange[1]) ~ ", so they match no file and every file would load again. Correct them to what metadata_filename gives (the whole path, without the bucket), or pass file_name_column. Nothing was marked") }}
        {%- endif -%}
        {%- set mod = 'null::timestamp' if mod_col not in types
              else (adapter.quote(mod_col) ~ " at time zone 'UTC'" if 'TIME ZONE' in (types[mod_col] | upper) else adapter.quote(mod_col) ~ '::timestamp') -%}
        {#- A row without a time says nothing about the version of its file: take the one that is there now, so that
            the file loads again if it is replaced later. -#}
        {%- set there = "__fi_seed_" ~ invocation_id | replace('-', '') -%}
        {%- do run_query("create or replace temp table " ~ there ~ " as "
              ~ _fi_listing(_fi_globs(location, node.config.get('list_glob'), node.config.get('file_pattern')), location, node.config.get('file_pattern'))) -%}
        {%- do run_query("begin; " ~ _fi_start_row_sql(ledger, key, gen) ~ "; insert into " ~ ledger ~ " by name select "
              ~ _fi_str(key) ~ " as target, " ~ _fi_str(gen) ~ " as generation, 'seed' as event, t.file_name, coalesce(t.last_modified, l.last_modified) as last_modified, sum(t.n)::bigint as rows_loaded, now() at time zone 'UTC' as loaded_at, "
              ~ _fi_str(invocation_id) ~ " as invocation_id from (select " ~ adapter.quote(file_col) ~ " as file_name, " ~ mod ~ " as last_modified, count(*) as n from "
              ~ relation ~ " where " ~ adapter.quote(file_col) ~ " is not null group by all) as t left join " ~ there ~ " as l on l.file_name = t.file_name group by all; commit") -%}
        {%- set seeded = "select file_name, last_modified from " ~ ledger ~ " where event = 'seed' and generation = " ~ _fi_str(gen) -%}
        {%- set n = run_query("select count(*) from (" ~ seeded ~ ")").rows[0][0] -%}
        {%- set files = run_query("select count(*), count(*) filter (exists (select 1 from (" ~ seeded ~ ") as s where s.file_name = l.file_name and (s.last_modified is null or date_trunc('second', s.last_modified) = date_trunc('second', l.last_modified)))) from " ~ there ~ " as l").rows[0] -%}
        {%- do run_query("drop table " ~ there) -%}
        {{ log("file_ingest_seed: " ~ relation ~ ": " ~ n ~ " files marked as loaded; " ~ files[1] ~ " of the " ~ files[0] ~ " files in the location are among them, the next run loads the others", info=True) }}
        {%- if mod_col not in types and files[1] | int -%}
          {{ log("file_ingest_seed: WARNING: " ~ relation ~ " has no column with metadata_file_last_modified, so nobody knows which version of a file its rows are from. The files are marked in the version that is there now. If one was replaced after it was loaded, its new rows are missing: use --full-refresh", info=True) }}
        {%- endif -%}
        {%- if n | int and files[0] | int and not files[1] | int -%}
          {{ log("file_ingest_seed: WARNING: " ~ relation ~ ": not one file in the location is marked. Compare the names and times in " ~ ledger ~ " with the files before the next run", info=True) }}
        {%- endif -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}
{%- endmacro %}

{# ---------------------------------------------------------------- dates and times ------- #}

{# CAST(text AS DATE | TIMESTAMP | TIMESTAMPTZ | TIME) as Snowflake's automatic format detection reads
   it, as temporary macros of this session: __fi_date(v, strict) and so on. strict: raise an error
   for text nobody can read; otherwise NULL (TRY_CAST).

   ISO text takes the first branch and costs little more than a plain cast. That branch is guarded,
   because DuckDB misreads some text without an error: '1/5/24' becomes year 1, and the PM of
   '2024-01-05 10:20:30 PM' is ignored. The rest adds what Snowflake accepts and DuckDB doesn't:
   M/D/YYYY with or without H:MM:SS, D-MON-YYYY, all-digit text as an epoch (seconds to nanoseconds,
   by size), an hour without minutes, a blank before the offset, RFC 2822. As in Snowflake, AM/PM is
   refused in dates and timestamps but accepted in TIME, a two-digit year is taken literally ('24' is
   year 24), and an offset cast to DATE or TIMESTAMP is dropped, keeping the wall clock.
   Checked against Snowflake value by value: tests/functional/file_ingest/snowflake_casts.py. #}
{% macro _fi_create_date_macros() -%}
  {%- set t = "trim(cast(v as varchar))" -%}
  {%- set last = "right(cast(v as varchar), 1)" -%}
  {%- set n = "cast(" ~ t ~ " as bigint)" -%}
  {%- set is_epoch = "regexp_full_match(" ~ t ~ ", '-?[0-9]{1,18}|[0-8][0-9]{18}')" -%}
  {%- set epoch = "make_timestamp(case when abs(" ~ n ~ ") < 31536000000 then " ~ n ~ " * 1000000 when abs(" ~ n ~ ") < 31536000000000 then " ~ n
        ~ " * 1000 when abs(" ~ n ~ ") < 31536000000000000 then " ~ n ~ " else " ~ n ~ " // 1000 end)" -%}
  {%- set iso = "regexp_full_match(" ~ t ~ ", '[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}(?:[T ][0-9]{1,2}(?::[0-9]{2}(?::[0-9]{2}(?:[.][0-9]*)?)?)?(?: ?(?:Z|[+-][0-9]{2}(?::?[0-9]{2})?))?)?')" -%}
  {%- set iso_text = "regexp_replace(regexp_replace(" ~ t ~ ", '^([^ T]+[T ][0-9]{1,2})( ?[Z+-].*)?$', '\\1:00\\2'), ' ([+-])', '\\1')" -%}
  {%- set other = "case when regexp_matches(" ~ t ~ ", '[0-9]') then try_strptime(regexp_replace(" ~ t ~ ", ' [+-][0-9]{4}$', ''), ['%m/%d/%Y', '%m/%d/%Y %H:%M:%S', '%d-%b-%Y', '%a, %d %b %Y %H:%M:%S']) end" -%}
  {%- set sql = [] -%}
  {%- for name, type, low in [('__fi_date', 'date', "date '0100-01-01'"), ('__fi_timestamp', 'timestamp', "timestamp '0100-01-01'"),
                              ('__fi_timestamptz', 'timestamptz', "timestamptz '0100-01-02 00:00:00+00'")] -%}
    {%- set tz = type == 'timestamptz' -%}
    {%- do sql.append("create or replace temp macro " ~ name ~ "(v, strict) as case
        when (" ~ last ~ " between '0' and '9' or " ~ last ~ " = 'Z') and try_cast(cast(v as varchar) as " ~ type ~ ") >= " ~ low ~ " then try_cast(cast(v as varchar) as " ~ type ~ ")
        when v is null then null
        when " ~ is_epoch ~ " then " ~ (epoch ~ " at time zone 'UTC'" if tz else "cast(" ~ epoch ~ " as " ~ type ~ ")") ~ "
        else coalesce(case when " ~ iso ~ " then try_cast(" ~ iso_text ~ " as " ~ type ~ ") end, "
          ~ ("case when regexp_matches(" ~ t ~ ", '[0-9]') then try_strptime(" ~ t ~ ", '%a, %d %b %Y %H:%M:%S %z') end, " if tz else "") ~ "cast(" ~ other ~ " as " ~ type ~ "),
          case when strict then cast('not a " ~ type ~ ": ' || cast(v as varchar) as " ~ type ~ ") end) end") -%}
  {%- endfor -%}
  {%- do sql.append("create or replace temp macro __fi_time(v, strict) as case
        when " ~ last ~ " between '0' and '9' and not contains(cast(v as varchar), '-') and not contains(cast(v as varchar), '/') and try_cast(cast(v as varchar) as time) is not null then try_cast(cast(v as varchar) as time)
        when v is null then null
        when " ~ is_epoch ~ " then cast(" ~ epoch ~ " as time)
        else coalesce(cast(case when contains(" ~ t ~ ", ':') then try_strptime(" ~ t ~ ", ['%H:%M:%S', '%H:%M', '%I:%M:%S %p', '%I:%M %p']) end as time),
          case when strict then cast('not a time: ' || cast(v as varchar) as time) end) end") -%}
  {%- do run_query(sql | join('; ')) -%}
{%- endmacro %}

{# Is this expression text taken from the file? A field, a JSON value, a cast to VARCHAR, or a text
   function whose first argument is one. Other casts to dates (from STRPTIME, say) are left alone. #}
{% macro _fi_is_text(node) -%}
  {%- set class = node.get('class') -%}
  {%- set name = (node.get('function_name') or '') | lower -%}
  {%- if class == 'COLUMN_REF' -%}
    {{ return(modules.re.match('^(c[0-9]+|metadata_filename)$', node['column_names'][-1] | lower) is not none) }}
  {%- elif class == 'OPERATOR' and node.get('type') == 'ARRAY_EXTRACT' -%}
    {{ return(node['children'][0].get('column_names') == ['__fi_j']) }}
  {%- elif class == 'CAST' -%}
    {{ return((node['type_expr'].get('type_name') or '') | upper in ('VARCHAR', 'TEXT', 'STRING')) }}
  {%- elif class == 'OPERATOR' and node.get('type') == 'OPERATOR_COALESCE' -%}
    {{ return(_fi_is_text(node['children'][0])) }}
  {%- elif class == 'FUNCTION' and name in ('->>', 'json_extract_string', '||', 'concat', 'regexp_extract', 'regexp_replace', 'replace', 'upper', 'lower', 'split_part') -%}
    {{ return(true) }}
  {%- elif class == 'FUNCTION' and name in ('nullif', 'trim', 'ltrim', 'rtrim', 'left', 'right', 'substr', 'substring') and node.get('arguments') -%}
    {{ return(_fi_is_text(node['arguments'][0]['expression'])) }}
  {%- endif -%}
  {{ return(false) }}
{%- endmacro %}

{# ---------------------------------------------------------------- the model's SELECT ---- #}

{# COPY INTO ... ON_ERROR = CONTINUE drops a row when any expression in it fails. DuckDB's
   TRY(expr) gives NULL when expr fails, so TRY([expr]) is NULL only then: a legitimate NULL is
   [NULL]. To wrap each select item, the SELECT is parsed by the server itself (json_serialize_sql),
   not with regular expressions. On the way:
   - references to earlier aliases of the same SELECT are replaced by their expression, because
     the aliases don't exist inside the guarded subquery;
   - a cast of raw text to a date or time reads what Snowflake reads (see above);
   - CAST(x AS VARCHAR(n)) fails when x is longer than n, as Snowflake does (DuckDB ignores n);
   - a column that the model reads by its header name, s."Customer Name", becomes a cN (see _fi_file_column);
   - c1 ->> '$.path' becomes an element of one list extracted once per document. DuckDB otherwise
     parses the document once per column and keeps every copy: 200 columns of 4 KB documents ran out
     of memory at 5.5 GB. #}
{% macro _fi_rewrite(node, ctx) -%}
  {%- if node is mapping -%}
    {%- if 'functions' in ctx and not ctx.get('subquery') -%}{%- do _fi_check_form(node, ctx) -%}{%- endif -%}
    {%- if node.get('class') == 'COLUMN_REF' -%}
      {%- set path = node['column_names'] -%}
      {%- set name = path[-1] | lower -%}
      {%- set numbered = modules.re.match('^c[0-9]+$', name) is not none -%}
      {%- if path | length == 1 and name in ctx.get('locals', []) -%}{{ return(node) }}{%- endif -%}
      {#- As in plain SQL, a column wins over an earlier alias of the same name; header_columns says which columns
          there are. Without it only the sender knows, so _fi_parse_model asks. -#}
      {%- if path | length == 1 and name in ctx['aliases'] and name not in ctx['stage_columns'] and not numbered and name not in (ctx.get('listed') or {}).get('owner', {}) -%}
        {%- if 'alias_refs' in ctx -%}{%- do ctx['alias_refs'].append(name) -%}{%- endif -%}
        {{ return(ctx['aliases'][name]) }}
      {%- endif -%}
      {%- if numbered -%}{%- do ctx['used'].append(name[1:] | int) -%}{%- do ctx.get('numbered', []).append(name) -%}{{ return(node) }}{%- endif -%}
      {#- Any other name is a column of the file, unless it belongs to something else: a subquery's own
          table, the whole row (the stage's alias), or a value that DuckDB writes without parentheses. -#}
      {%- if 'named' in ctx and name not in ctx['stage_columns'] and (path | length == 2 and path[0] | lower == ctx['stage']
             or path | length == 1 and not ctx.get('subquery') and name != ctx['stage'] and name not in ctx['sql_values']) -%}
        {%- set column = {} -%}{%- do column.update(node) -%}
        {%- do column.update({'column_names': path[:-1] + ['c' ~ _fi_file_column(path[-1], ctx)]}) -%}
        {{ return(column) }}
      {%- endif -%}
      {%- if path | length == 1 and name == 'user' and 'named' in ctx and not ctx.get('subquery') -%}{%- do ctx['alias_refs'].append('user') -%}{%- endif -%}
      {{ return(node) }}
    {%- endif -%}
    {%- if node.get('class') == 'LAMBDA' -%}
      {%- set own = [] -%}
      {%- for x in ([node['lhs']] if node['lhs'].get('class') == 'COLUMN_REF' else node['lhs'].get('arguments', []) | map(attribute='expression') | list) -%}
        {%- if x.get('column_names') -%}{%- do own.append(x['column_names'][-1] | lower) -%}{%- endif -%}
      {%- endfor -%}
      {%- set sub = {} -%}{%- do sub.update(ctx) -%}{%- do sub.update({'locals': ctx.get('locals', []) + own}) -%}
      {%- set out = {} -%}{%- do out.update(node) -%}{%- do out.update({'expr': _fi_rewrite(node['expr'], sub)}) -%}
      {{ return(out) }}
    {%- endif -%}
    {%- if node.get('class') == 'SUBQUERY' and not ctx.get('subquery') -%}
      {%- set sub = {} -%}{%- do sub.update(ctx) -%}{%- do sub.update({'subquery': true}) -%}
      {{ return(_fi_rewrite(node, sub)) }}
    {%- endif -%}
    {%- if node.get('class') == 'FUNCTION' and node.get('function_name') in ('->>', 'json_extract_string') and ctx.get('json_get') -%}
      {%- set doc = node['arguments'][0]['expression'] -%}
      {%- set path = node['arguments'][1]['expression'] -%}
      {%- set text = (path.get('literal') or {}).get('text') | string -%}
      {%- if doc.get('class') == 'COLUMN_REF' and doc['column_names'][-1] | lower == 'c1' and path.get('class') == 'CONSTANT' and text.startswith('$') and '*' not in text -%}
        {%- if text not in ctx['paths'] -%}{%- do ctx['paths'].append(text) -%}{%- endif -%}
        {%- set n = fromjson(tojson(ctx['one'])) -%}
        {%- do n['literal'].update({'text': (ctx['paths'].index(text) + 1) | string}) -%}
        {{ return(_fi_rewrite(ctx['json_get'], {'aliases': {'__fi_n': n}, 'stage_columns': [], 'used': []})) }}
      {%- endif -%}
    {%- endif -%}
    {%- set out = {} -%}
    {%- for k, v in node.items() -%}
      {%- do out.update({k: _fi_rewrite(v, ctx) if (v is mapping or (v is iterable and v is not string)) else v}) -%}
    {%- endfor -%}
    {%- if node.get('class') == 'CAST' and node['type_expr'].get('children')
           and (node['type_expr'].get('type_name') or '') | upper in ('VARCHAR', 'TEXT', 'STRING', 'CHAR', 'BPCHAR', 'NVARCHAR') -%}
      {%- set sub = {'aliases': {'__fi_x': out['child'], '__fi_n': node['type_expr']['children'][0]}, 'stage_columns': [], 'used': []} -%}
      {%- set guarded = _fi_rewrite(ctx['varchar_try' if node['try_cast'] else 'varchar_cast'], sub) -%}
      {{ return(guarded) }}
    {%- endif -%}
    {%- if node.get('class') == 'CAST' and ctx.get('dates') -%}
      {%- set macro_name = {'DATE': '__fi_date', 'TIMESTAMP': '__fi_timestamp', 'DATETIME': '__fi_timestamp', 'TIMESTAMPTZ': '__fi_timestamptz',
            'TIMESTAMP WITH TIME ZONE': '__fi_timestamptz', 'TIME': '__fi_time'}.get((node['type_expr'].get('type_name') or '') | upper) -%}
      {%- if macro_name and _fi_is_text(out['child']) -%}
        {%- set call = fromjson(tojson(ctx['dates']['try' if node['try_cast'] else 'cast'])) -%}
        {%- do call.update({'function_name': macro_name, 'alias': node.get('alias', '')}) -%}
        {%- if call.get('qualified_name') -%}{%- do call.update({'qualified_name': {'path': [macro_name]}}) -%}{%- endif -%}
        {%- do call['arguments'][0].update({'expression': out['child']}) -%}
        {{ return(call) }}
      {%- endif -%}
    {%- endif -%}
    {{ return(out) }}
  {%- elif node is iterable and node is not string -%}
    {%- set out = [] -%}
    {%- for v in node -%}{%- do out.append(_fi_rewrite(v, ctx) if (v is mapping or (v is iterable and v is not string)) else v) -%}{%- endfor -%}
    {{ return(out) }}
  {%- else -%}
    {{ return(node) }}
  {%- endif -%}
{%- endmacro %}

{# Each item of the SELECT has to be one value per row of the file, made from columns it names: the items are
   paired with the table's columns, and the rows counted. So only the forms known to be that are accepted. #}
{% macro _fi_check_form(node, ctx) -%}
  {%- set class = node.get('class') -%}
  {%- set form = none -%}
  {%- if class and class not in ('COLUMN_REF', 'CONSTANT', 'CAST', 'FUNCTION', 'OPERATOR', 'COMPARISON', 'CONJUNCTION', 'CASE', 'BETWEEN', 'COLLATE', 'LAMBDA', 'LAMBDA_REF', 'SUBQUERY', 'TYPE') -%}
    {%- set form = {'STAR': 'SELECT * and COLUMNS(...)', 'WINDOW': 'a window function', 'POSITIONAL_REFERENCE': 'a column by number (#1)', 'PARAMETER': 'a parameter', 'DEFAULT': 'DEFAULT'}.get(class, class) -%}
  {%- elif node.get('type') == 'OPERATOR_UNPACK' -%}{%- set form = '*COLUMNS(...)' -%}
  {%- elif class == 'COLUMN_REF' and node['column_names'] | length == 1 and node['column_names'][0] | lower == ctx['stage'] and ctx['stage'] not in ctx['aliases'] and ctx['stage'] not in ctx.get('locals', []) -%}
    {%- set form = 'the whole row (' ~ node['column_names'][0] ~ ')' -%}
  {%- elif class == 'FUNCTION' -%}
    {%- if node['function_name'] | lower in ('unnest', 'unlist') -%}{%- set form = node['function_name'] ~ ', which changes the number of rows' -%}{%- endif -%}
    {%- do ctx['functions'].append(node['function_name'] | lower) -%}
  {%- endif -%}
  {%- if form -%}{{ exceptions.raise_compiler_error("file_ingest: name the columns: each item of the SELECT must be one expression over columns it names. Not supported: " ~ form ~ ". Do that in the next model") }}{%- endif -%}
{%- endmacro %}

{# The number of a column that the model reads by its header name. With header_columns, that of the entry
   with this name or alias; without, the names are numbered as they come. #}
{% macro _fi_file_column(name, ctx) -%}
  {%- set key = _fi_name(name) -%}
  {%- set listed = ctx['listed'] -%}
  {%- if key not in ctx['named'] -%}
    {%- set at = [] -%}
    {%- for names in (listed or {}).get('entries', []) if key in names -%}{%- do at.append(listed['entries'].index(names) + 1) -%}{%- endfor -%}
    {%- if listed and not at -%}{{ exceptions.raise_compiler_error('file_ingest: the model reads "' ~ name ~ '", which is not in header_columns') }}{%- endif -%}
    {%- if at | length > 1 -%}{{ exceptions.raise_compiler_error('file_ingest: the model reads "' ~ name ~ '", but header_columns has that name ' ~ at | length ~ ' times; read those columns as cN, by their place in header_columns') }}{%- endif -%}
    {%- do ctx['named'].update({key: {'number': at[0] if at else ctx['named'] | length + 1, 'spelled': []}}) -%}
  {%- endif -%}
  {%- set column = ctx['named'][key] -%}
  {%- if name | lower not in column['spelled'] | map('lower') | list -%}{%- do column['spelled'].append(name) -%}{%- endif -%}
  {%- do ctx['used'].append(column['number']) -%}
  {{ return(column['number']) }}
{%- endmacro %}

{# Parse the model. listed: header_columns, see _fi_header_names. Returns {alias, width, used (the numbers of the
   columns it reads), numbered (the cN it has), named (the columns it reads by name: {name: {number, spelled}}), paths,
   items: [{sql, guard}]}; guard: the expression reads the
   files and could fail (a plain column can't; one that reads nothing, such as uuid(), may be
   volatile, which TRY refuses). any_name: the files have a header that is not listed, so they can have a
   column of any name. #}
{% macro _fi_parse_model(model_sql, stage_columns, is_json, listed=none, any_name=false) -%}
  {%- set r = run_query("select json_serialize_sql(" ~ _fi_str(model_sql) ~ "),
        json_serialize_sql('select case when length(cast(__fi_x as varchar)) > __fi_n then cast(cast(''value longer than VARCHAR length '' || __fi_n as integer) as varchar) else cast(__fi_x as varchar) end'),
        json_serialize_sql('select case when length(try_cast(__fi_x as varchar)) <= __fi_n then try_cast(__fi_x as varchar) end'),
        json_serialize_sql('select 1'), json_serialize_sql('select __fi_j[__fi_n]'),
        json_serialize_sql('select __fi_date(__fi_x, true), __fi_date(__fi_x, false)')") -%}
  {%- set ast = fromjson(r.rows[0][0]) -%}
  {%- if ast['error'] -%}{{ exceptions.raise_compiler_error("file_ingest: the model's SQL does not parse: " ~ ast.get('error_message')) }}{%- endif -%}
  {%- set node = ast['statements'][0]['node'] -%}
  {%- set src = node.get('from_table') or {} -%}
  {%- if ast['statements'] | length != 1 or node['type'] != 'SELECT_NODE' or src.get('type') != 'BASE_TABLE' or src.get('table_name') != '__file_ingest_stage__'
        or node.get('where_clause') or node.get('group_expressions') or node.get('having') or node.get('qualify') or node.get('sample') or node.get('modifiers')
        or node['cte_map']['map'] -%}
    {{ exceptions.raise_compiler_error("file_ingest: a model must be one SELECT ... FROM external_stage() with no WHERE, GROUP BY, QUALIFY, ORDER BY, WITH or join (as in COPY INTO)") }}
  {%- endif -%}
  {%- set ctx = {'aliases': {}, 'stage_columns': stage_columns, 'used': [], 'paths': [],
        'stage': (src.get('alias') or '__file_ingest_stage__') | lower, 'numbered': [], 'named': {}, 'listed': listed, 'alias_refs': [], 'functions': [],
        'sql_values': ['current_catalog', 'current_date', 'current_role', 'current_schema', 'current_time', 'current_timestamp', 'current_user',
                       'localtime', 'localtimestamp', 'session_user', 'user'],
        'dates': {'cast': fromjson(r.rows[0][5])['statements'][0]['node']['select_list'][0],
                  'try': fromjson(r.rows[0][5])['statements'][0]['node']['select_list'][1]},
        'one': fromjson(r.rows[0][3])['statements'][0]['node']['select_list'][0],
        'json_get': fromjson(r.rows[0][4])['statements'][0]['node']['select_list'][0] if is_json else none,
        'varchar_cast': fromjson(r.rows[0][1])['statements'][0]['node']['select_list'][0],
        'varchar_try': fromjson(r.rows[0][2])['statements'][0]['node']['select_list'][0]} -%}
  {%- set items = [] -%}
  {%- set rows = [] -%}
  {%- for item in node['select_list'] -%}
    {%- set expr = _fi_rewrite(item, ctx) -%}
    {%- if item.get('alias') -%}{%- do ctx['aliases'].update({item['alias'] | lower: expr}) -%}{%- endif -%}
    {%- set text = tojson(expr) -%}
    {%- set reads_stage = '"COLUMN_REF"' in text -%}
    {%- do items.append({'guard': reads_stage and expr['class'] != 'COLUMN_REF'}) -%}
    {%- set stmt = fromjson(r.rows[0][3]) -%}
    {%- set bare = {} -%}
    {%- do bare.update(expr) -%}{%- do bare.update({'alias': ''}) -%}
    {%- do stmt['statements'][0]['node'].update({'select_list': [bare]}) -%}
    {%- do rows.append("(" ~ loop.index0 ~ ", " ~ _fi_str(tojson(stmt)) ~ ")") -%}
  {%- endfor -%}
  {#- Columns read by name, without a list of them: any file can have a column called like an alias of the
      SELECT, and SQL would take the column. Harmless only if the alias is that column. -#}
  {%- for name in ctx['alias_refs'] if any_name or ctx['named'] and not listed or name == 'user' and name not in ctx['aliases'] and ctx['named'] -%}
    {%- if name not in ctx['aliases'] -%}
      {{ exceptions.raise_compiler_error('file_ingest: "user" without the stage\'s alias is the name of the database user. Write ' ~ ctx['stage'] ~ '."user" for the column of the file, or current_user for the database user') }}
    {%- elif name not in ctx['named'] or ctx['aliases'][name].get('class') != 'COLUMN_REF' or ctx['aliases'][name]['column_names'][-1] != 'c' ~ ctx['named'][name]['number'] -%}
      {{ exceptions.raise_compiler_error('file_ingest: "' ~ name ~ '" is an alias in the SELECT and could also be a column of the file. Write ' ~ ctx['stage'] ~ '."' ~ name ~ '" for the column of the file, or repeat the expression that the alias stands for. (With header_columns the columns are known, and an alias can be used if none of them has its name)') }}
    {%- endif -%}
  {%- endfor -%}
  {%- if ctx['functions'] -%}
    {%- set called = [] -%}{%- for name in ctx['functions'] | unique -%}{%- do called.append(_fi_str(name)) -%}{%- endfor -%}
    {%- set aggregates = run_query("select lower(function_name) from duckdb_functions() where lower(function_name) in (" ~ called | join(', ') ~ ") group by 1 having bool_and(function_type = 'aggregate') order by 1").rows -%}
    {%- if aggregates | length -%}{{ exceptions.raise_compiler_error("file_ingest: " ~ aggregates[0][0] ~ " is an aggregate function, but each item of the SELECT must be one value per row of the file. Do that in the next model") }}{%- endif -%}
  {%- endif -%}
  {%- set texts = run_query("select json_deserialize_sql(j::json) from (values " ~ rows | join(', ') ~ ") as t(i, j) order by i") -%}
  {%- for t in texts.rows -%}{%- do items[loop.index0].update({'sql': t[0][7:]}) -%}{%- endfor -%}
  {{ return({'alias': src.get('alias') or '__file_ingest_stage__', 'width': ([1] + ctx['used']) | max, 'used': ctx['used'] | unique | list, 'numbered': ctx['numbered'] | unique | list, 'named': ctx['named'], 'paths': ctx['paths'], 'items': items}) }}
{%- endmacro %}

{# ---------------------------------------------------------------- file format ----------- #}

{# Defaults are Snowflake's: no quote character, null_if '\N', no trimming. #}
{% macro _fi_format(raw) -%}
  {%- set known = ['type', 'delimiter', 'skip_header', 'quote', 'null_if', 'trim_space', 'encoding', 'replace_invalid_characters', 'escape_unenclosed_field'] -%}
  {%- for k in raw -%}{%- if k not in known -%}{{ exceptions.raise_compiler_error("file_ingest: unknown file_format key '" ~ k ~ "' (known: " ~ known | join(', ') ~ ")") }}{%- endif -%}{%- endfor -%}
  {%- set type = (raw.get('type') or 'csv') | lower -%}
  {%- set null_if = raw.get('null_if', ['\\N']) -%}
  {%- set enc = (raw.get('encoding') or 'utf-8') | lower | replace('_', '-') -%}
  {%- set f = {
        'type': type, 'delimiter': raw.get('delimiter', ','), 'skip': raw.get('skip_header', 0) | int, 'skip_given': 'skip_header' in raw, 'quote': raw.get('quote') or '',
        'null_if': [null_if] if null_if is string else (null_if or []), 'trim': raw.get('trim_space', false),
        'latin1': enc in ('iso-8859-1', 'iso88591', 'latin-1', 'latin1'), 'replace': raw.get('replace_invalid_characters', false),
        'escape': raw.get('escape_unenclosed_field') or ''} -%}
  {%- if type not in ('csv', 'json') -%}{{ exceptions.raise_compiler_error("file_ingest: file_format type must be csv or json, not " ~ type) }}{%- endif -%}
  {%- if not f['latin1'] and enc not in ('utf-8', 'utf8') -%}{{ exceptions.raise_compiler_error("file_ingest: encoding must be utf-8 or iso-8859-1, not " ~ enc) }}{%- endif -%}
  {%- if f['delimiter'] | length != 1 or f['quote'] | length > 1 or f['escape'] not in ('', '\\') -%}
    {{ exceptions.raise_compiler_error("file_ingest: delimiter and quote are single characters, and escape_unenclosed_field is a backslash or absent") }}
  {%- endif -%}
  {{ return(f) }}
{%- endmacro %}

{% macro _fi_rx(ch) -%}{{ return('\\x{' ~ ch.encode('utf-16-be').hex() ~ '}') }}{%- endmacro %}

{# One field and one record as RE2 patterns, for the exact parser. Outside quotes a CR is never data: it ends
   the record, and if no LF follows the exact parser rejects the records on both sides of it. #}
{% macro _fi_grammar(f) -%}
  {%- set d = _fi_rx(f['delimiter']) -%}
  {%- set q = _fi_rx(f['quote']) if f['quote'] else '' -%}
  {%- set sp = ' *' if f['trim'] else '' -%}
  {%- set bs = '\\\\' if f['escape'] else '' -%}
  {%- set esc = '\\\\[^\\n]|' if f['escape'] else '' -%}
  {%- set any = '(?:' ~ esc ~ '[^' ~ d ~ '\\r\\n' ~ bs ~ '])' -%}
  {%- if q -%}
    {%- set quoted = q ~ '(?:[^' ~ q ~ ']|' ~ q ~ q ~ ')*' ~ q -%}
    {#- With trimming, blanks before a quote are not data, so an unquoted field can't start with one. -#}
    {%- set plain = sp ~ '(?:(?:' ~ esc ~ '[^' ~ q ~ d ~ '\\r\\n' ~ bs ~ (' ' if f['trim'] else '') ~ '])' ~ any ~ '*)?' -%}
    {%- set field = '(?:' ~ f.get('lead', sp) ~ quoted ~ sp ~ '|' ~ plain ~ ')' -%}
  {%- else -%}
    {%- set field = any ~ '*' -%}
  {%- endif -%}
  {#- lines: a record whose CRs are all in a quoted field or before an LF. -#}
  {{ return({'field': field, 'lines': field ~ '(?:' ~ d ~ field ~ ')*\\r?(?:\\n|$)', 'record': field ~ '(?:' ~ d ~ field ~ ')*(?:\\r?(?:\\n|$)|\\r)'}) }}
{%- endmacro %}

{# ---------------------------------------------------------------- columns by header name - #}

{# A column name as it is compared: any run of blanks, tabs and line breaks is one blank, none at the ends, in
   lower case. _fi_name_sql does the same to the names in a file: DuckDB's lower() takes each character by itself,
   Python's makes a sigma at the end of a word another letter, and two of one I with a dot. And its trim() takes off
   the blanks of Unicode, but not the four control characters that Python's strip() takes too. #}
{% macro _fi_name(n) -%}
  {%- set out = [] -%}
  {%- for ch in modules.re.sub('[ \t\n\r\f\v\x85\u2028\u2029]+', ' ', n | string).strip(' \xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u202f\u205f\u3000') -%}{%- do out.append(ch.lower()[:1] | replace('ς', 'σ')) -%}{%- endfor -%}
  {{ return(out | join('')) }}
{%- endmacro %}
{% macro _fi_name_sql(x) -%}{{ return("translate(lower(trim(regexp_replace(coalesce(" ~ x ~ ", ''), '[ \\t\\n\\r\\f\\v\\x{85}\\x{2028}\\x{2029}]+', ' ', 'g'))), 'ς', 'σ')") }}{%- endmacro %}

{# header_columns, or a list like it, as {'entries': the names of c1, c2, ... (each a list: name, aliases), 'owner':
   {name: its entry}}. Names are compared by _fi_name. #}
{% macro _fi_header_names(columns, setting='header_columns') -%}
  {%- if columns is string or columns is mapping -%}{{ exceptions.raise_compiler_error("file_ingest: header_columns is a list with the header name of c1, c2, ...") }}{%- endif -%}
  {%- set entries = [] -%}{%- set owner = {} -%}
  {%- for column in columns -%}
    {%- set names = [] -%}
    {%- for n in ([column] if column is string else column) -%}{%- do names.append(_fi_name(n)) -%}{%- endfor -%}
    {%- if not names or '' in names -%}{{ exceptions.raise_compiler_error("file_ingest: " ~ setting ~ " has an empty name at position " ~ loop.index) }}{%- endif -%}
    {%- for n in names -%}
      {%- if owner.get(n, names) != names -%}{{ exceptions.raise_compiler_error("file_ingest: " ~ setting ~ " uses the name '" ~ n ~ "' for two different columns") }}{%- endif -%}
      {%- do owner.update({n: names}) -%}
    {%- endfor -%}
    {%- do entries.append(names) -%}
  {%- endfor -%}
  {{ return({'entries': entries, 'owner': owner}) }}
{%- endmacro %}

{# How the model's columns are found in the files, checked. none: by position, which a file with a header
   gets only if the model asks for it. By name: {'entries': the names of c1, c2, ... (each a list: name, aliases),
   'listed': whether that is the whole header (header_columns) or only what the model reads,
   'used': the numbers of the columns the model reads, 'ignore': names, 'repeats': the entries that a file may
   have more than once, 'rows': the layouts that rows may have which are not as wide as their file's header
   ({'width', 'map', 'copies'} each), 'search': how many lines from the top may hold the header, 'headerless':
   the columns of files without one, 'by_position': what to do with a header that can't be matched}. #}
{% macro _fi_header_config(f, parsed, listed) -%}
  {%- set width = parsed['width'] -%}{%- set used = parsed['used'] -%}
  {%- set named = [] -%}{%- for c in parsed['named'].values() -%}{%- do named.append('"' ~ c['spelled'][0] ~ '"') -%}{%- endfor -%}
  {%- set match = config.get('match_columns') -%}
  {%- set on_mismatch = config.get('on_header_mismatch', default='reject') -%}
  {%- set aliases = config.get('header_aliases') or {} -%}
  {%- set has_header = f['type'] == 'csv' and f['skip'] > 0 -%}
  {%- if match not in (none, 'name', 'position') -%}{{ exceptions.raise_compiler_error("file_ingest: match_columns must be name or position, not " ~ match) }}{%- endif -%}
  {%- if on_mismatch not in ('reject', 'position') -%}{{ exceptions.raise_compiler_error("file_ingest: on_header_mismatch must be reject or position, not " ~ on_mismatch) }}{%- endif -%}
  {%- if f['type'] == 'json' and named -%}{{ exceptions.raise_compiler_error("file_ingest: a JSON document has one column, c1, but the model reads " ~ named | join(', ') ~ "; read a value as s.c1 ->> '$.name'") }}{%- endif -%}
  {%- if listed and not has_header -%}{{ exceptions.raise_compiler_error("file_ingest: header_columns needs a csv file_format with skip_header of 1 or more; the last skipped line is the header") }}{%- endif -%}
  {%- if (named or match == 'name') and not has_header -%}
    {{ exceptions.raise_compiler_error("file_ingest: " ~ ("the model reads " ~ named | join(', ') ~ " by name" if named else "match_columns = 'name'") ~ ", but skip_header is " ~ ("0" if f['skip_given'] else "not set") ~ ", so the files have no header. Set skip_header if they do (the last skipped line is the header), else read the columns as c1, c2, ...") }}
  {%- endif -%}
  {%- if match == 'position' -%}
    {%- if listed or named -%}{{ exceptions.raise_compiler_error("file_ingest: match_columns = 'position' contradicts " ~ ("header_columns" if listed else "the names in the SELECT, " ~ named | join(', ') ~ ": a column read by position is called c1, c2, ...")) }}{%- endif -%}
  {%- endif -%}
  {%- if not listed and not named -%}
    {%- if config.get('header_ignore') or config.get('header_repeats') or config.get('on_header_mismatch') or aliases or config.get('row_layouts') or config.get('header_search') or config.get('headerless_layout') -%}{{ exceptions.raise_compiler_error("file_ingest: header_aliases, header_ignore, header_repeats, row_layouts, header_search, headerless_layout and on_header_mismatch need the names of the columns: in the SELECT, or in header_columns") }}{%- endif -%}
    {%- if has_header and used and match != 'position' -%}
      {{ exceptions.raise_compiler_error("file_ingest: the files have a header (skip_header is " ~ f['skip'] ~ "), but the model reads " ~ parsed['numbered'][:3] | join(', ') ~ (", ..." if parsed['numbered'] | length > 3 else "")
           ~ " by position. If the sender adds, drops or moves a column, the values end up in the wrong columns without an error. Either match the columns by name: write s.\"Header Name\" in place of s."
           ~ parsed['numbered'][0] ~ ", or keep the numbers and list the header in header_columns. Or, to read by position anyway, set match_columns = 'position'. See docs/file-ingest.md in dbt-hardcharger") }}
    {%- endif -%}
    {%- if f['type'] == 'csv' and not f['skip_given'] and used and match != 'position' -%}
      {{ exceptions.raise_compiler_error("file_ingest: file_format has no skip_header, so nobody said whether the files have a header, and the model reads " ~ parsed['numbered'][0] ~ " by position. If they have none, set skip_header to 0. If they do, set it to the number of lines up to the header and read the columns by name (s.\"Header Name\" or header_columns). Or, to read by position whatever the files have, set match_columns = 'position'. See docs/file-ingest.md in dbt-hardcharger") }}
    {%- endif -%}
    {{ return(none) }}
  {%- endif -%}
  {%- if listed -%}
    {%- if aliases -%}{{ exceptions.raise_compiler_error("file_ingest: with header_columns, write aliases in it (['zip', 'postal_code'] in place of 'zip'), not in header_aliases") }}{%- endif -%}
    {%- if width > listed['entries'] | length -%}{{ exceptions.raise_compiler_error("file_ingest: the model reads c" ~ width ~ ", but header_columns names only " ~ listed['entries'] | length ~ " columns") }}{%- endif -%}
    {%- set names = listed -%}
  {%- else -%}
    {%- if parsed['numbered'] -%}{{ exceptions.raise_compiler_error("file_ingest: the model reads " ~ named[0] ~ " by name and " ~ parsed['numbered'][0] ~ " by position. Name both, or list the header in header_columns, which gives " ~ parsed['numbered'][0] ~ " a name") }}{%- endif -%}
    {%- if on_mismatch == 'position' -%}{{ exceptions.raise_compiler_error("file_ingest: on_header_mismatch = 'position' needs header_columns: names in the SELECT don't say where the columns are") }}{%- endif -%}
    {%- if aliases is not mapping -%}{{ exceptions.raise_compiler_error("file_ingest: header_aliases maps a name in the SELECT to its other names, for example {'zip': ['postal_code']}") }}{%- endif -%}
    {%- set columns = [] -%}{%- set given = {} -%}
    {%- for name, others in aliases.items() -%}
      {%- if _fi_name(name) not in parsed['named'] -%}{{ exceptions.raise_compiler_error("file_ingest: header_aliases has '" ~ name ~ "', which the model does not read by that name") }}{%- endif -%}
      {%- do given.update({_fi_name(name): [others] if others is string else others | list}) -%}
    {%- endfor -%}
    {%- for name in parsed['named'] -%}{%- do columns.append([name] + given.get(name, [])) -%}{%- endfor -%}
    {%- set names = _fi_header_names(columns, setting='header_aliases') -%}
  {%- endif -%}
  {%- set entries = names['entries'] -%}{%- set owner = names['owner'] -%}
  {%- set ignore = [] -%}
  {%- set given = config.get('header_ignore', default=[]) -%}
  {%- for n in ([given] if given is string else given) -%}
    {%- if _fi_name(n) in owner -%}{{ exceptions.raise_compiler_error("file_ingest: '" ~ n ~ "' is in header_ignore, but " ~ ("header_columns has it" if listed else "the model reads it")) }}{%- endif -%}
    {%- do ignore.append(_fi_name(n)) -%}
  {%- endfor -%}
  {%- set repeats = [] -%}
  {%- set given = config.get('header_repeats') or [] -%}
  {%- if given is mapping -%}{{ exceptions.raise_compiler_error("file_ingest: header_repeats is a list of the names that a file may have more than once") }}{%- endif -%}
  {%- for n in ([given] if given is string else given) -%}
    {%- if _fi_name(n) not in owner -%}{{ exceptions.raise_compiler_error("file_ingest: header_repeats has '" ~ n ~ "', which " ~ ("header_columns does not list" if listed else "the model does not read by that name")) }}{%- endif -%}
    {%- do repeats.append(owner[_fi_name(n)]) -%}
  {%- endfor -%}
  {%- set wanted = [] -%}{%- for i in used -%}{%- if entries[i - 1] not in wanted -%}{%- do wanted.append(entries[i - 1]) -%}{%- endif -%}{%- endfor -%}
  {%- set search = config.get('header_search', default=0) -%}
  {%- if search is not integer or search is boolean or search < 0 or search > 100 -%}{{ exceptions.raise_compiler_error("file_ingest: header_search is the number of lines from the top that may hold the header, up to 100") }}{%- endif -%}
  {%- set headerless = config.get('headerless_layout') -%}
  {%- set layouts = [] -%}
  {%- for layout in config.get('row_layouts', default=[]) + ([headerless] if headerless else []) -%}
    {%- if layout is string or layout is mapping -%}{{ exceptions.raise_compiler_error("file_ingest: " ~ ("headerless_layout is a list of column names" if headerless and loop.last else "row_layouts is a list of layouts, each a list of column names")) }}{%- endif -%}
    {%- set names = [] -%}
    {%- for n in layout -%}
      {%- do names.append(_fi_name(n)) -%}
      {%- if names[-1] not in owner and names[-1] not in ignore -%}{%- do ignore.append(names[-1]) -%}{%- endif -%}
    {%- endfor -%}
    {%- do layouts.append(names) -%}
  {%- endfor -%}
  {%- set h = {'entries': entries, 'listed': listed is not none, 'names': owner.keys() | list, 'used': used, 'wanted': wanted, 'ignore': ignore, 'repeats': repeats, 'rows': [], 'search': search, 'headerless': layouts.pop() if headerless else none, 'by_position': on_mismatch == 'position'} -%}
  {%- if headerless -%}
    {%- set m = _fi_match_header(h['headerless'], h) -%}
    {%- if m['error'] -%}{{ exceptions.raise_compiler_error("file_ingest: headerless_layout: " ~ m['error']) }}{%- endif -%}
  {%- endif -%}
  {%- set widths = [] -%}
  {%- for names in layouts -%}
    {%- if names | length in widths -%}{{ exceptions.raise_compiler_error("file_ingest: two of the row_layouts have " ~ names | length ~ " columns, so a row's width can't tell them apart") }}{%- endif -%}
    {%- do widths.append(names | length) -%}
    {%- set m = _fi_match_header(names, h) -%}
    {%- if m['error'] -%}{{ exceptions.raise_compiler_error("file_ingest: row_layouts, the one with " ~ names | length ~ " columns: " ~ m['error']) }}{%- endif -%}
    {%- do h['rows'].append({'width': names | length, 'map': m['map'][:width], 'copies': m['copies']}) -%}
  {%- endfor -%}
  {{ return(h) }}
{%- endmacro %}

{# A header name for the log and the ledger: without control characters, line separators and characters
   that change the direction of the text. #}
{% macro _fi_shown(name) -%}{{ return(modules.re.sub('[\x00-\x1f\x7f-\x9f\u200b-\u200f\u2028-\u202e\u2060-\u206f\ufeff]', '', name)) }}{%- endmacro %}

{# Match one file header (a list of names) with the expected one. Returns
     map      for c1, c2, ... the field of the file to read, or 0 for a missing column; a column the
              model doesn't read keeps its own number
     layout   a short description for the ledger; 'expected' if there is nothing to say
     extra    names of columns nobody asked for
     missing  names of columns the model reads and the file lacks
     copies   for each column of header_repeats that the model reads and the file has more than once, its name
              and the numbers of all its fields ({'name', 'at'}). The map has the first of them
     error    why the header can't be matched with certainty, else none
   Certain means, for the columns the model reads: each name occurs as often as expected or not at all,
   (header_repeats: or more), and no missing column has an unknown one in its place, which would look like a
   rename. If the model gives only the names it reads (listed is false), nobody knows what is next to a
   column. Then any other column could be the missing one, and the others say nothing by themselves. #}
{% macro _fi_match_header(header, h) -%}
  {%- set entries = h['entries'] -%}
  {%- set found = {} -%}{%- set unknown = [] -%}
  {%- for name in header -%}
    {%- set position = loop.index -%}
    {%- if name in h['names'] -%}
      {%- for names in entries if name in names -%}{%- if loop.first -%}
        {%- set key = names | join('\n') -%}
        {%- do found.update({key: found.get(key, []) + [position]}) -%}
      {%- endif -%}{%- endfor -%}
    {%- elif name not in h['ignore'] -%}{%- do unknown.append(position) -%}{%- endif -%}
  {%- endfor -%}
  {%- set ns = namespace(error="the header has a NUL byte; is the file UTF-16?" if '\x00' in header | join('') else none, before=0, reordered=false) -%}
  {%- set at_all = [] -%}{%- set map = [] -%}{%- set missing = [] -%}{%- set copies = [] -%}{%- set repeated = [] -%}{%- set renamed = [] -%}{%- set seen = {} -%}
  {%- for names in entries -%}
    {%- set number = loop.index -%}
    {%- set read = number in h['used'] -%}
    {%- set key = names | join('\n') -%}
    {%- set at = found.get(key, []) -%}
    {%- set nth = seen.get(key, 0) -%}
    {%- do seen.update({key: nth + 1}) -%}
    {%- set expected = entries | select('equalto', names) | list | length -%}
    {%- set repeats = names in h['repeats'] -%}
    {%- if read and at and at | length != expected and not repeats and not ns.error -%}
      {%- set ns.error = "header has '" ~ names | join("' or '") ~ "' " ~ at | length ~ " times instead of " ~ expected -%}
    {%- endif -%}
    {#- Where the column is. One of header_repeats is in each of its places, however often it is listed. -#}
    {%- set places = at if repeats else at[nth:nth + 1] -%}
    {%- set position = places[0] if places else 0 -%}
    {%- do at_all.append(places) -%}
    {%- do map.append(position if read else number) -%}
    {%- if not places -%}{%- if read -%}{%- do missing.append(names[0]) -%}{%- endif -%}
    {%- else -%}
      {%- if read and header[position - 1] != names[0] -%}{%- do renamed.append(names[0] ~ ' as ' ~ _fi_shown(header[position - 1])) -%}{%- endif -%}
      {%- if read and repeats and places | length > 1 and names[0] not in repeated -%}
        {%- do copies.append({'name': names[0], 'at': places}) -%}{%- do repeated.append(names[0]) -%}
      {%- endif -%}
      {%- set later = places | select('gt', ns.before) | list -%}
      {%- if later -%}{%- set ns.before = later[0] -%}
      {%- elif not (repeats and nth) -%}{%- set ns.reordered = true -%}{%- set ns.before = position -%}{%- endif -%}
    {%- endif -%}
  {%- endfor -%}
  {#- Is an unknown column where a missing one should be, between the same neighbours? That
      is anywhere from the first copy of the left one to the last copy of the right one. If those are not in
      order, nobody knows the place. -#}
  {%- for position in map -%}{%- if not position and not ns.error -%}
    {%- set i = loop.index0 -%}
    {%- set left = at_all[:i] | select | list -%}
    {%- set right = at_all[i:] | select | list -%}
    {%- set lo = left[-1][0] if left else 0 -%}
    {%- set hi = right[0][-1] if right else header | length + 1 -%}
    {%- for u in unknown -%}
      {%- if not ns.error and not h['listed'] -%}
        {%- set others = [] -%}{%- for x in unknown -%}{%- do others.append("'" ~ _fi_shown(header[x - 1]) ~ "'") -%}{%- endfor -%}
        {%- set ns.error = "header lacks '" ~ entries[i][0] ~ "'. If it was renamed, add the new name to header_aliases; it could be " ~ others[:8] | join(', ') ~ (' or one of ' ~ (others | length - 8) ~ ' more' if others | length > 8 else '')
              ~ ". If these files never had it, list the header in header_columns, and it is read as NULL" -%}
      {%- elif not ns.error and (lo >= hi or lo < u < hi) -%}
        {%- set ns.error = "header lacks '" ~ entries[i][0] ~ "' and has an unknown '" ~ _fi_shown(header[u - 1]) ~ "' in its place: if it was renamed, add the new name as an alias in header_columns, else add it to header_ignore" -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}{%- endfor -%}
  {%- set extra = [] -%}{%- for u in unknown -%}{%- do extra.append(_fi_shown(header[u - 1]) or '(no name)') -%}{%- endfor -%}
  {%- set notes = [] -%}
  {%- if missing -%}{%- do notes.append('missing: ' ~ missing | join(', ')) -%}{%- endif -%}
  {%- if not h['listed'] -%}{%- set ns.reordered = false -%}{%- set extra = [] -%}{%- endif -%}
  {%- if extra -%}{%- do notes.append('extra: ' ~ extra | join(', ')) -%}{%- endif -%}
  {%- if renamed -%}{%- do notes.append('renamed: ' ~ renamed | join(', ')) -%}{%- endif -%}
  {%- if repeated -%}{%- do notes.append('repeated: ' ~ repeated | join(', ')) -%}{%- endif -%}
  {%- if ns.reordered -%}{%- do notes.append('reordered') -%}{%- endif -%}
  {%- set changed = notes or not h['listed'] or header | length != entries | length -%}
  {{ return({'map': map, 'copies': copies, 'extra': extra, 'tell': changed and (notes or h['listed']), 'missing': missing, 'error': ns.error, 'layout': header | length ~ ' columns' ~ ('; ' if notes else '') ~ notes | join('; ') if changed else 'expected'}) }}
{%- endmacro %}

{# header_repeats: why a row can't be read, as SQL: a column that the file has more than once has not the same
   value everywhere. copies: of _fi_match_header; values: the SQL of each field, by its number. #}
{% macro _fi_copies_differ(copies, values) -%}
  {%- set whens = [] -%}
  {%- for column in copies -%}
    {%- set differ = [] -%}
    {%- for i in column['at'][1:] -%}{%- do differ.append(values[column['at'][0]] ~ " is distinct from " ~ values[i]) -%}{%- endfor -%}
    {%- do whens.append("when " ~ differ | join(' or ') ~ " then " ~ _fi_str("the file has the column '" ~ _fi_shown(column['name']) ~ "' more than once, with different values")) -%}
  {%- endfor -%}
  {{ return("case " ~ whens | join(' ') ~ " end" if whens else "null::varchar") }}
{%- endmacro %}

{# The fields of a header line, as raw text. #}
{% macro _fi_header_fields(line, f, grammar) -%}
  {{ return("regexp_extract_all(" ~ _fi_str(f['delimiter']) ~ " || " ~ line ~ ", " ~ _fi_str(_fi_rx(f['delimiter']) ~ '(' ~ grammar['field'] ~ ')') ~ ", 1)") }}
{%- endmacro %}

{% macro _fi_clean_header(x) -%}{{ return("regexp_replace(ltrim(coalesce(" ~ x ~ ", ''), chr(65279)), '\\r$', '')") }}{%- endmacro %}

{# At the end of a run: how many more header layouts there were than the log described, the columns that they lack, and
   the extra columns in them that it didn't name. #}
{% macro _fi_tell_layouts(told, ledger) -%}
  {%- if told['more'] -%}
    {%- set extra = told['extra'] | reject('in', told['shown']) | list -%}
    {{ log(model.name ~ ": " ~ ("WARNING: " if extra else "") ~ told['more'] | length ~ " more header layout(s) in " ~ told['more'].values() | sum ~ " file(s); the column layout of " ~ ledger ~ " has the one of each file"
         ~ (". Extra columns in them that are not loaded: " ~ extra[:10] | join(', ') ~ (" and " ~ (extra | length - 10) ~ " more" if extra | length > 10 else "") if extra else "")
         ~ (". Columns that some of them lack, which are NULL: " ~ told['missing'] | join(', ') if told['missing'] else ""), info=True) }}
  {%- endif -%}
{%- endmacro %}

{# Say in the log which files of a batch are not loaded, or read by position after all, and why: the five most
   frequent reasons, and how many more there are. #}
{% macro _fi_tell_rejects(tmp, batch, ledger) -%}
  {%- set reasons = run_query("select coalesce(reject, layout), count(*), arg_min(file_name, last_modified), any_value(reject) is null from " ~ tmp ~ "plan where batch = " ~ batch ~ " and (reject is not null or starts_with(layout, 'by position; ')) group by 1 order by 2 desc, 1").rows -%}
  {%- for file in reasons[:5] -%}
    {{ log(model.name ~ ": WARNING: " ~ file[1] ~ " file(s) " ~ ("read" if file[3] else "not loaded, and tried again by the next run") ~ ", for example " ~ file[2] ~ ": " ~ file[0], info=True) }}
  {%- endfor -%}
  {%- if reasons[5:] -%}
    {{ log(model.name ~ ": WARNING: " ~ reasons[5:] | sum(attribute=1) ~ " more file(s) not loaded or read by position, for " ~ reasons[5:] | length ~ " other reason(s); see first_error and layout in " ~ ledger, info=True) }}
  {%- endif -%}
{%- endmacro %}

{# When columns are matched by name, the header is one CSV record: it begins in line skip_header and, if names in
   quotes have line breaks, goes on over several lines. Two parts of a text (body):
     record  that record, with its line end; NULL if it is one line, or never ends (then the line stands alone)
     above   the text up to there, with the header in one line, its line breaks replaced by blanks. Everything
             that counts lines or compares headers then works as for any other file
     below   the rest of the text #}
{% macro _fi_long_header(f, grammar) -%}
  {%- set top = '^(?:[^\\n]*\\n){' ~ (f['skip'] - 1) ~ '}\\x{FEFF}?' -%}
  {%- set record = "regexp_extract(body, " ~ _fi_str(top ~ '(' ~ grammar['record'] ~ ')') ~ ", 1)" -%}
  {%- set top = "regexp_extract(body, " ~ _fi_str(top) ~ ")" -%}
  {{ return({'record': "case when contains(" ~ _fi_header_line(f) ~ ", " ~ _fi_str(f['quote']) ~ ") and contains(rtrim(" ~ record ~ ", chr(13) || chr(10)), chr(10))
        and (ends_with(" ~ record ~ ", chr(10)) or length(" ~ top ~ ") + length(" ~ record ~ ") = length(body)) then " ~ record ~ " end",
      'above': top ~ " || " ~ _fi_fold('long_header') ~ " || chr(10)", 'below': "substr(body, length(" ~ top ~ ") + length(long_header) + 1)"}) }}
{%- endmacro %}

{% macro _fi_fold(x) -%}{{ return("regexp_replace(rtrim(" ~ x ~ ", chr(13) || chr(10)), '[\\r\\n]+', ' ', 'g')") }}{%- endmacro %}

{# Why skip_header can't be right for a file, or NULL. lines: how many lines are above the data (columns by
   position) or above the header (by name). They must not end inside a record; and if a record that looks like a
   header spans lines, by position no others may be skipped after it, because they are data.
   Otherwise skipped lines are only text: a quote that one of them opens doesn't reach into the data. So if by
   name line skip_header is a whole record, it is the header: a part of a longer one has a closing quote. #}
{% macro _fi_skip_error(f, grammar, lines, by_name) -%}
  {%- if not lines or not f['quote'] -%}{{ return("null::varchar") }}{%- endif -%}
  {%- set top = "regexp_extract(body, " ~ _fi_str('^\\x{FEFF}?((?:[^\\n]*(?:\\n|$)){' ~ lines ~ '})') ~ ", 1)" -%}
  {%- set open = "regexp_replace(" ~ top ~ ", " ~ _fi_str('^(?:' ~ grammar['record'] ~ ')+') ~ ", '')" -%}
  {%- set records = "list_filter(regexp_extract_all(" ~ top ~ ", " ~ _fi_str(grammar['record']) ~ "), lambda r: rtrim(r, chr(13) || chr(10)) <> '')" -%}
  {%- set next = "regexp_extract(body, " ~ _fi_str('^\\x{FEFF}?(?:[^\\n]*(?:\\n|$)){' ~ lines ~ '}([^\\r\\n]*)') ~ ", 1)" -%}
  {%- set whole = "regexp_full_match(" ~ next ~ ", " ~ _fi_classify_line(f) ~ ")" -%}
  {%- set fields = _fi_header_fields("rtrim(r, chr(13) || chr(10))", f, grammar) -%}
  {{ return("case when not contains(" ~ top ~ ", " ~ _fi_str(f['quote']) ~ ") " ~ ("or " ~ whole ~ " " if by_name else "") ~ "then null when not regexp_full_match(" ~ top ~ ", " ~ _fi_str('(?:' ~ grammar['record'] ~ ')*') ~ ")
        then case when regexp_matches(" ~ open ~ " || substr(body, length(regexp_extract(body, '^\\x{FEFF}?')) + length(" ~ top ~ ") + 1), " ~ _fi_str('^(?:' ~ grammar['record'] ~ ')') ~ ") then "
        ~ _fi_str("skip_header is " ~ f['skip'] ~ (", but that line is inside a record that begins further up" if by_name else ", but that line ends inside a record: a value in quotes, probably a name in the header, goes on in the next line")
                  ~ (". Set it to the line in which the header begins" if by_name else ". Read the columns by name: then the header is one record, whatever its number of lines")) ~ " end "
        ~ ("" if by_name else "when len(list_filter(" ~ records ~ "[:-2], lambda r: contains(rtrim(r, chr(13) || chr(10)), chr(10)) and len(" ~ fields ~ ") > 1 and len(list_filter(" ~ fields ~ ", lambda x: trim(x) not in ('', " ~ _fi_str(f['quote'] * 2) ~ "))) * 2 > len(" ~ fields ~ "))) > 0
        then " ~ _fi_str("skip_header is " ~ f['skip'] ~ ", which skips a record of several lines, probably the header, and at least one record after it, which would be lost. Read the columns by name: then the header is one record, whatever its number of lines")) ~ " end") }}
{%- endmacro %}

{# Whether all lines of a file end alike: DuckDB's strict reader fails if not. Then a blank line in the list of lines
   may be the second half of a CRLF. With abort that error ends the run, as rejecting the file would. #}
{% macro _fi_uniform(f, file, skip_errors) -%}
  {%- set sql = "select count(*) from (" ~ _fi_lines_reader(f, _fi_str(file), strict='true') ~ ")" -%}
  {%- if not skip_errors -%}{%- do run_query(sql) -%}{{ return(true) }}{%- endif -%}
  {{ return(adapter.run_file_read(sql=sql) is none) }}
{%- endmacro %}

{# A line in which each field is quoted as a whole or has no quote at all, as a pattern. #}
{% macro _fi_classify_line(f) -%}
  {%- set d = _fi_rx(f['delimiter']) -%}{%- set q = _fi_rx(f['quote']) -%}
  {%- set field = '(?:' ~ q ~ '(?:[^' ~ q ~ '\\r\\n]|' ~ q ~ q ~ ')*' ~ q ~ '|[^' ~ q ~ d ~ '\\r\\n]*)' -%}
  {{ return(_fi_str(field ~ '(?:' ~ d ~ field ~ ')*')) }}
{%- endmacro %}

{# Compressed or very large files with a header of several lines, or with something above the data that DuckDB's
   reader could take for more than a line: a quote that is not closed, or bytes that are not UTF-8. And those with
   a backslash if escape_unenclosed_field is set, which DuckDB's reader doesn't know. They become
   text for the exact parser, made from their lines. The list of lines doesn't say how a line ended, and if a
   file has LF first and CRLF later, it has a blank line after each CRLF. So blank lines between records are
   left out (parser 'large' doesn't count them either), and line breaks inside values are LF, which the
   log says. The other files get plan.top, see _fi_drop_top. #}
{% macro _fi_retext_large(tmp, batch, f, grammar, by_name, max_bytes, skip_errors) -%}
  {%- set skip = f['skip'] -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "tops as select url, count(*) filter (ink) as n, coalesce(bool_or(" ~ ("line is not null and not regexp_full_match(ltrim(line, chr(65279)), " ~ _fi_large_record(f) ~ ")" if f['quote'] else "false") ~ "), false) as odd, bool_or(not ink) as blank, false as invalid from
        (select *, rowid - min(rowid) over (partition by url) + 1 as line_no from " ~ tmp ~ "lines) where line_no <= " ~ skip ~ " group by url;
        update " ~ tmp ~ "tops set invalid = true where url in (select file_path from " ~ tmp ~ "unread_lines join " ~ tmp ~ "unread_lines_in using (scan_id, file_id) where line <= " ~ skip ~ ");
        update " ~ tmp ~ "plan as p set top = t.n from " ~ tmp ~ "tops as t where t.url = p.url and p.parser = 'large' and p.batch = " ~ batch) -%}
  {%- set files = run_query("select url, " ~ _fi_open('url') ~ " from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser = 'large' and url in (select url from " ~ tmp ~ "tops where odd or invalid union all select url from " ~ tmp ~ "lines where escapes)").rows -%}
  {%- set mixed = "some of its lines end in LF, others in CRLF, so it is not certain where the data starts. Make the line ends the same, or send it uncompressed" -%}
  {%- for file in run_query("select url, " ~ _fi_open('url') ~ " from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser = 'large' and url in (select url from " ~ tmp ~ "tops where blank and not odd and not invalid)").rows if not _fi_uniform(f, file[1], skip_errors) -%}
    {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = " ~ _fi_str("there are blank lines above the data of this compressed or large file, and " ~ mixed) ~ " where url = " ~ _fi_str(file[0])) -%}
  {%- endfor -%}
  {%- do run_query("drop table " ~ tmp ~ "tops") -%}
  {%- set long = _fi_long_header(f, grammar) if by_name and f['quote'] else none -%}
  {%- set breaks = namespace(files=0) -%}
  {%- set ends = "chr(13) || chr(10)" -%}
  {%- for file in files -%}
    {%- set here = " where url = " ~ _fi_str(file[0]) -%}
    {%- set bad = "from " ~ tmp ~ "unread_lines join " ~ tmp ~ "unread_lines_in using (scan_id, file_id) where file_path = " ~ _fi_str(file[0]) -%}
    {#- In a file with CRLF, the character after a CR alone is missing from the list, unless new_line is LF, which
        makes two line ends of each CRLF. So if the two differ, there is such a CR.
        A line that isn't UTF-8 is missing from the list. Above the data only their number matters. -#}
    {%- set lines = "select coalesce(line, '') as line, row_number() over () as n from (" ~ _fi_lines_reader(f, _fi_str(file[1]), ', ignore_errors = true') ~ ")" -%}
    {%- set body = "select repeat(chr(10), (select count(distinct line) " ~ bad ~ " and line <= " ~ skip ~ ")) || string_agg(line, chr(10) order by n) as body from (" ~ lines ~ ")" -%}
    {%- set cut = '^(?:[^\\n]*(?:\\n|$)){' ~ skip ~ '}' -%}
    {%- set above = "regexp_extract(body, " ~ _fi_str(cut) ~ ")" -%}
    {%- set below = "substr(body, length(" ~ above ~ ") + 1)" -%}
    {%- set parts = "case when long_header is null then " ~ above ~ " else " ~ long['above'] ~ " end as above, case when long_header is null then " ~ below ~ " else " ~ long['below'] ~ " end as below" if long else above ~ " as above, " ~ below ~ " as below" -%}
    {%- do run_query("create or replace temp table " ~ tmp ~ "whole as select body, bad_top, above, length(below) as size, regexp_extract_all(below, " ~ _fi_str(grammar['record'] ~ '|[^\\n]*\\n?') ~ ") as records
          from (select body, " ~ _fi_skip_error(f, grammar, skip - 1 if by_name else skip, by_name) ~ " as bad_top, " ~ parts ~ " from (select body, " ~ (long['record'] if long else "null") ~ " as long_header from (" ~ body ~ ")))") -%}
    {%- set full = "list_filter(records, lambda r: rtrim(r, " ~ ends ~ ") <> '')" -%}
    {%- set found = run_query("select bad_top, strlen(body), exists(select 1 " ~ bad ~ " and line > " ~ skip ~ "), coalesce(list_sum(list_transform(records, lambda r: length(r))), 0) = size,
          len(list_filter(" ~ full ~ ", lambda r: contains(rtrim(r, " ~ ends ~ "), chr(10)))),
          len(list_filter(string_split(above, chr(10))[:" ~ skip ~ "], lambda x: x = '')) > 0,
          (select sum(strlen(line)) from (" ~ lines ~ ")) is distinct from (select sum(strlen(line)) from (" ~ _fi_lines_reader(f, _fi_str(file[1]), ", ignore_errors = true, new_line = '\\n'") ~ ")) from " ~ tmp ~ "whole").rows[0] -%}
    {%- set ns = namespace(why=found[0]) -%}
    {%- set kind = "this compressed or large file has a backslash in it, and escape_unenclosed_field needs its whole text, but " if run_query("select 1 from " ~ tmp ~ "lines where escapes and url = " ~ _fi_str(file[0]) ~ " limit 1").rows | length
          else "the lines above the data of this compressed or large file have line breaks or open quotes in them or are not valid UTF-8, and " -%}
    {%- if ns.why -%}
    {%- elif found[1] > [max_bytes, 256000000] | max -%}{%- set ns.why = kind ~ "its text is larger than exact_parser_max_mb. Raise that, or send smaller files" -%}
    {%- elif found[2] -%}{%- set ns.why = kind ~ "some lines of its data are not valid UTF-8. Correct the file, or send it uncompressed" -%}
    {%- elif found[5] and not _fi_uniform(f, file[1], skip_errors) -%}{%- set ns.why = kind ~ mixed -%}
    {%- elif found[6] -%}{%- set ns.why = kind ~ "some of its lines end in CR alone. Make the line ends the same" -%}
    {%- elif not found[3] -%}{%- set ns.why = "the server read the file, but could not account for all of its text" -%}
    {%- endif -%}
    {%- if ns.why -%}
      {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = " ~ _fi_str(ns.why) ~ here) -%}
    {%- else -%}
      {%- if found[4] -%}{%- set breaks.files = breaks.files + 1 -%}{%- endif -%}
      {%- do run_query("create temp table if not exists " ~ tmp ~ "text as select url, parser, null::varchar as body, size, last_modified, null::varchar as header from " ~ tmp ~ "plan where false; insert into " ~ tmp ~ "text by name
            select url, 'exact' as parser, size, last_modified, body" ~ (", " ~ _fi_header_line(f) ~ " as header" if by_name else "") ~ " from (select url, size, last_modified, (select above || array_to_string(" ~ full ~ ", '') from " ~ tmp ~ "whole) as body from " ~ tmp ~ "plan" ~ here ~ "); update " ~ tmp ~ "plan set parser = 'exact'" ~ here) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if breaks.files -%}
    {{ log(model.name ~ ": WARNING: " ~ breaks.files ~ " compressed or large file(s) that were read from the list of their lines have line breaks inside values; each is LF now, whatever it was (a CRLF can give two)", info=True) }}
  {%- endif -%}
  {%- if files -%}{%- do run_query("drop table if exists " ~ tmp ~ "whole") -%}{%- endif -%}
{%- endmacro %}

{# The header line of a file, from its text. #}
{% macro _fi_header_line(f) -%}
  {{ return("regexp_extract(body, " ~ _fi_str('^(?:[^\\n]*\\n){' ~ (f['skip'] - 1) ~ '}([^\\n]*)') ~ ", 1)") }}
{%- endmacro %}

{# The names in each distinct line of a table (.., line), as a query for line and names; [] if the line is
   not well-formed. #}
{% macro _fi_line_names(table, f, grammar) -%}
  {%- set field = _fi_field_value('x', {'trim': true, 'quote': f['quote'], 'escape': f['escape'], 'null_if': []}) -%}
  {{ return("select line, case when regexp_full_match(line, " ~ _fi_str(grammar['record']) ~ ") then list_transform(" ~ _fi_header_fields('line', f, grammar)
        ~ ", lambda x: " ~ _fi_name_sql(field) ~ ") else [] end as names from (select distinct line from " ~ table ~ ")") }}
{%- endmacro %}

{# header_search and headerless_layout, for the files without a header where skip_header says: there
   are few, so they are read once more, and their text is changed to what skip_header expects. The
   exact parser then reads them like any other file. Returns notes for the ledger, by the
   line of the header (0: none); the table found has the line of each file.
     header_search      the first line, of so many from the top, with half of the names the model reads is the
                        header; if there is none, the one with the most known names of those that are this feed's
                        (_fi_is_ours). The lines above it are skipped
     headerless_layout  the file has no header if its first record has exactly this many fields, none
                        of them is a known column name, and one is empty or starts with a digit,
                        which a header's don't. #}
{% macro _fi_find_headers(tmp, f, h, grammar, slices, strange, known) -%}
  {%- set files = "select url, size from " ~ tmp ~ "plan where parser <> 'large' and " ~ strange -%}
  {%- set n = run_query("select count(*) from (" ~ files ~ ")").rows[0][0] | int -%}
  {%- if not n -%}{{ return({}) }}{%- endif -%}
  {%- do _fi_read_text("create or replace temp table " ~ tmp ~ "moved as", files, n, slices, _fi_text(f), "'exact'", "'exact'", f=f) -%}
  {#- Line 0 is the first record; another line that begins a record of several lines stands for all of it. -#}
  {%- set at = '\\x{FEFF}?' ~ grammar['record'] -%}
  {%- set rest = "array_to_string(string_split(regexp_extract(body, '^(?:[^\\n]*(?:\\n|$)){0,1000}'), chr(10))[line_no:], chr(10))" -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "top as select url, line_no, lines, " ~ _fi_clean_header('line') ~ " as line from (
        select url, 0 as line_no, 1 as lines, regexp_replace(regexp_extract(ltrim(body, chr(65279)), " ~ _fi_str('^(?:' ~ grammar['record'] ~ ')') ~ "), '\r?\n$', '') as line from " ~ tmp ~ "moved
        union all select url, line_no, case when record <> '' then 1 + length(rtrim(record, chr(13) || chr(10))) - length(replace(rtrim(record, chr(13) || chr(10)), chr(10), '')) else 1 end, case when record <> '' then " ~ _fi_fold('record') ~ " else line end from (select url, line_no, line, case when " ~ ("contains(line, " ~ _fi_str(f['quote']) ~ ")" if f['quote'] else "false") ~ " then regexp_extract(" ~ rest ~ ", " ~ _fi_str('^(?:' ~ at ~ ')') ~ ") end as record
          from (select url, body, unnest(range(1, " ~ h['search'] + 1 ~ ")) as line_no, unnest(list_resize(string_split(regexp_extract(body, '^(?:[^\n]*(?:\n|$)){0," ~ h['search'] ~ "}'), chr(10)), " ~ h['search'] ~ ")) as line from " ~ tmp ~ "moved)))") -%}
  {%- set names = [] -%}{%- for x in (h['names'] + (h['headerless'] or [])) | unique if x -%}{%- do names.append(_fi_str(x)) -%}{%- endfor -%}
  {%- set headerless = "line_no = 0 and len(names) = " ~ h['headerless'] | length ~ " and not list_has_any(names, [" ~ names | join(', ') ~ "]) and len(list_filter(names, lambda x: regexp_matches(x, '^([-+]?[0-9]|$)'))) > 0" if h['headerless'] else 'false' -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "found as
        with parsed as (select url, line_no, names, list_filter(names, lambda x: x <> '') as filled, len(list_intersect(names, [" ~ known | join(', ') ~ "])) as hits, " ~ _fi_known_names(h, 'names') ~ " as known from " ~ tmp ~ "top join (" ~ _fi_line_names(tmp ~ 'top', f, grammar) ~ ") using (line))
        , placed as (select url, coalesce(min(line_no) filter (line_no > 0 and " ~ _fi_has_half(h) ~ "), arg_max(line_no, known * 1000000 - line_no) filter (line_no > 0 and " ~ _fi_is_ours(h) ~ "), min(line_no) filter (" ~ headerless ~ ")) as header_line from parsed group by url having header_line is not null)
        select f.url, f.header_line, w.known as known, w.line_no > 0 and w." ~ _fi_has_half(h) ~ " as half, count(*) filter (p.line_no between 1 and f.header_line - 1 and len(p.filled) * 2 > len(w.filled) and (len(list_distinct(p.filled)) * 2 > len(w.filled) or len(list_filter(p.filled, lambda x: regexp_matches(x, '^[-+]?[0-9]'))) > 0)) as data_above,
          count(*) filter (p.line_no between 1 and f.header_line - 1 and len(p.filled) > 1 and len(list_filter(p.filled, lambda x: regexp_matches(x, '^[-+]?[0-9]'))) > 0) as rows_above
        from placed as f join parsed as p using (url) join parsed as w on w.url = f.url and w.line_no = f.header_line group by all") -%}
  {#- A file whose own header line will do, if only just: another line must be a better one. -#}
  {%- set own_half = "coalesce(" ~ _fi_has_half(h) ~ ", false)" -%}
  {%- set own_known = _fi_known_names(h, 'names') -%}
  {%- do run_query("delete from " ~ tmp ~ "found where url in (select url from " ~ tmp ~ "found as f join " ~ tmp ~ "headers as h using (url) where h.ours and (" ~ own_half ~ " or not f.half and (f.header_line = 0 or f.known <= " ~ own_known ~ ")))") -%}
  {%- if h['search'] -%}
    {#- Is there a line below the header that could be it as well? Then one of them is a list of columns, or the file was
        put together from two: a guess would read the wrong columns without a word. It has as many known names, or at
        least half of those the model reads and little else. One known name alone can be a value, and
        a line with a number is a row (unless the number begins a known name). So can a line inside a quoted value be. The other lines
        of a header of several lines are part of it, and the same header once more has the same columns. -#}
    {%- do run_query("create or replace temp table " ~ tmp ~ "rivals as
          with chosen as (select url, header_line as line_no, known, half from " ~ tmp ~ "found where header_line > 0
            union all select url, " ~ f['skip'] ~ ", " ~ own_known ~ ", " ~ own_half ~ " from " ~ tmp ~ "headers where ours and url in (select url from " ~ tmp ~ "moved) and url not in (select url from " ~ tmp ~ "found))
          , parsed as (select url, line_no, names, len(list_intersect(names, [" ~ known | join(', ') ~ "])) as hits from " ~ tmp ~ "top join (" ~ _fi_line_names(tmp ~ 'top', f, grammar) ~ ") using (line))
          , lines as (select url, line_no, names, " ~ own_known ~ " as known, " ~ own_half ~ " as half, " ~ _fi_is_ours(h) ~ " as ours, len(list_filter(names, lambda x: x <> '')) as filled, len(list_filter(names, lambda x: regexp_matches(x, '^[-+]?[0-9]') and not list_contains([" ~ names | join(', ') ~ "]::varchar[], x))) > 0 as numbers from parsed)
          , ends as (select c.*, c.line_no + coalesce(t.lines, 1) - 1 as last_line, l.names from chosen as c left join " ~ tmp ~ "top as t on t.url = c.url and t.line_no = c.line_no left join lines as l on l.url = c.url and l.line_no = c.line_no)
          select c.url, c.line_no as first_line, min(p.line_no) as other_line from ends as c join lines as p using (url) where p.line_no > c.last_line and p.ours and p.known > 1 and p.names is distinct from c.names and not p.numbers
            and not exists (select 1 from " ~ tmp ~ "top as q where q.url = p.url and q.line_no >= c.line_no and p.line_no > q.line_no and p.line_no < q.line_no + q.lines)
            and (p.known >= c.known and (p.half or not c.half) or p.half and p.known * 2 > p.filled) group by all") -%}
    {%- do run_query("update " ~ tmp ~ "plan as p set reject = 'line ' || r.first_line || ' and line ' || r.other_line || ' could both be the header' from " ~ tmp ~ "rivals as r where r.url = p.url; delete from " ~ tmp ~ "headers where url in (select url from " ~ tmp ~ "rivals); delete from " ~ tmp ~ "found where url in (select url from " ~ tmp ~ "rivals); drop table " ~ tmp ~ "rivals") -%}
  {%- endif -%}
  {#- A title or a note is one text, maybe repeated in every cell, or fills few of the cells. A line above the
      header that fills most of them with different texts, or has a number, may be data of a file put together
      from two, which must not be skipped without a word. -#}
  {%- do run_query("update " ~ tmp ~ "plan as p set reject = 'the header is in line ' || f.header_line || ', but ' || f.data_above || ' line(s) above it could be data, which would be lost' from " ~ tmp ~ "found as f where f.url = p.url and f.data_above > 0; delete from " ~ tmp ~ "headers where url in (select url from " ~ tmp ~ "found where data_above > 0); delete from " ~ tmp ~ "found where data_above > 0") -%}
  {%- set layout = [] -%}{%- for x in h['headerless'] or [] -%}{%- do layout.append(_fi_str(x)) -%}{%- endfor -%}
  {%- do run_query("update " ~ tmp ~ "headers as h set names = f.names, ours = true from (select f.url, case when f.header_line = 0 then [" ~ layout | join(', ') ~ "]::varchar[] else l.names end as names from " ~ tmp ~ "found as f
        join " ~ tmp ~ "top as t on t.url = f.url and t.line_no = f.header_line join (" ~ _fi_line_names(tmp ~ 'top', f, grammar) ~ ") as l on l.line = t.line) as f where f.url = h.url") -%}
  {%- set notes = {} -%}
  {%- for at in run_query("select distinct header_line from " ~ tmp ~ "found order by 1").rows -%}
    {%- set at = at[0] | int -%}
    {%- set here = "select url from " ~ tmp ~ "found where header_line = " ~ at -%}
    {%- do run_query("delete from " ~ tmp ~ "text where url in (" ~ here ~ "); insert into " ~ tmp ~ "text by name select url, parser, size, last_modified, repeat(chr(10), " ~ f['skip'] ~ ") || "
          ~ ("regexp_replace(body, " ~ _fi_str('^(?:[^\\n]*(?:\\n|$)){' ~ (at - 1) ~ '}(?:\\x{FEFF}?' ~ grammar['record'] ~ '|[^\\n]*(?:\\n|$))') ~ ", '')" if at else "ltrim(body, chr(65279))") ~ " as body from " ~ tmp ~ "moved where url in (" ~ here ~ "); update " ~ tmp ~ "plan set parser = 'exact' where url in (" ~ here ~ ")") -%}
    {%- do notes.update({at: "header in line " ~ at if at else "no header"}) -%}
  {%- endfor -%}
  {%- do run_query(_fi_drop_sql(tmp, ['moved', 'top'])) -%}
  {{ return(notes) }}
{%- endmacro %}

{# Whether a header is this feed's, as SQL over names (of _fi_line_names) and hits, how many of the names that the
   model reads are in it: at least half of them. Or, if header_columns lists the feed's names, seen from the file: it
   has at least 5 of them, at most one in ten of its names is not known, and the model reads one or more. A line of
   data has no such names, and a few common ones (id, name, date) say nothing about whose header it is. #}
{% macro _fi_has_half(h) -%}{{ return("hits * 2 >= " ~ h['wanted'] | length) }}{%- endmacro %}
{% macro _fi_is_ours(h) -%}
  {%- set half = _fi_has_half(h) -%}
  {%- if not h['listed'] -%}{{ return(half) }}{%- endif -%}
  {{ return("(" ~ half ~ " or hits > 0 and " ~ _fi_known_names(h, 'names') ~ " >= 5 and (len(list_distinct(names)) - " ~ _fi_known_names(h, ['names', 'ignore']) ~ ") * 10 <= len(list_distinct(names)))") }}
{%- endmacro %}

{% macro _fi_known_names(h, keys) -%}
  {%- set known = [] -%}{%- for key in ([keys] if keys is string else keys) -%}{%- for x in h[key] -%}{%- do known.append(_fi_str(x)) -%}{%- endfor -%}{%- endfor -%}
  {{ return("len(list_intersect(names, [" ~ known | join(', ') ~ "]))") }}
{%- endmacro %}

{# Decide for each file of a batch how its fields map to c1, c2, ...: fills layout, map_id and reject in the
   plan. Returns {'maps': {map_id: positions}, 'copies': {map_id: copies, see _fi_match_header}}; 0 is by position,
   which the expected header also gets, so that it is read exactly as without header_columns. A header is
   described in the log once per run, the first five in full (told; see _fi_tell_layouts). Text of a header that is not recognised is never shown: it may be data. #}
{% macro _fi_read_headers(tmp, batch, f, h, grammar, width, told, slices) -%}
  {%- set lines = ["select url, header from " ~ tmp ~ "text"] -%}
  {%- for file in run_query("select url, " ~ _fi_open('url') ~ " from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser = 'large'").rows -%}
    {%- do lines.append("select " ~ _fi_str(file[0]) ~ " as url, (select line from read_csv(" ~ _fi_str(file[1]) ~ ", auto_detect = false, header = false, delim = chr(31), quote = '', escape = '', columns = {'line': 'VARCHAR'}, strict_mode = false, ignore_errors = true, parallel = false, buffer_size = 4000000" ~ (", encoding = 'latin-1'" if f['latin1'] else '') ~ ") limit 1 offset " ~ (f['skip'] - 1) ~ ") as header") -%}
  {%- endfor -%}
  {%- if not run_query("select 1 from duckdb_tables() where temporary and table_name = '" ~ tmp ~ "text'").rows | length -%}{%- set lines = lines[1:] -%}{%- endif -%}
  {%- if not lines -%}{{ return({'maps': {0: range(1, width + 1) | list}, 'copies': {}}) }}{%- endif -%}  {#- every file was refused already -#}
  {%- set known = [] -%}{%- for names in h['wanted'] -%}{%- for n in names -%}{%- do known.append(_fi_str(n)) -%}{%- endfor -%}{%- endfor -%}
  {%- set line = _fi_clean_header('header') -%}
  {#- Each of these readers takes a buffer at once: of the default 32 MB for each of 1000 files is more than most
      servers have. -#}
  {%- for some in lines | batch(50) -%}
    {%- do run_query(("create or replace temp table " ~ tmp ~ "tops as" if loop.first else "insert into " ~ tmp ~ "tops") ~ " select url, " ~ line ~ " as line from (" ~ some | join(' union all ') ~ ")") -%}
  {%- endfor -%}
  {#- Most files share one header line, so parse each different line once. -#}
  {%- do run_query("create or replace temp table " ~ tmp ~ "headers as select *, coalesce(" ~ _fi_is_ours(h) ~ ", false) as ours from (select url, names, hits from " ~ tmp ~ "tops join (select line, names, len(list_intersect(names, [" ~ known | join(', ') ~ "])) as hits from (" ~ _fi_line_names(tmp ~ 'tops', f, grammar) ~ ")) using (line))") -%}
  {%- set maps = {0: range(1, width + 1) | list} -%}
  {%- set ids = {maps[0] ~ [] | string: 0} -%}
  {%- set copies = {} -%}
  {#- Not this feed's header, or no header at all. -#}
  {%- set strange = "url in (select url from " ~ tmp ~ "headers where not ours)" -%}
  {%- set weak = "url in (select url from " ~ tmp ~ "headers where not coalesce(" ~ _fi_has_half(h) ~ ", false))" -%}
  {%- if h['search'] -%}
    {#- A line with only some of the names can stand above the real header, and these files can't be searched. -#}
    {%- do run_query("update " ~ tmp ~ "headers set ours = false where " ~ weak ~ " and url in (select url from " ~ tmp ~ "plan where parser = 'large')") -%}
  {%- endif -%}
  {#- Even a header with every name may be a list of columns above the real one, so header_search looks at every file of the batch. -#}
  {%- set notes = _fi_find_headers(tmp, f, h, grammar, slices, "url in (select url from " ~ tmp ~ "headers)" if h['search'] else strange, known) if h['search'] or h['headerless'] else {} -%}
  {%- set why = "'unrecognised header: it has ' || h.hits || ' of ' || " ~ h['wanted'] | length ~ " || ' expected names'" -%}
  {%- do run_query("update " ~ tmp ~ "plan as p set " ~ ("layout = 'by position; ' || " if h['by_position'] else "reject = ") ~ why ~ " from " ~ tmp ~ "headers as h where h.url = p.url and p." ~ strange) -%}
  {%- for file in run_query("select to_json(names)::varchar as names, count(*) as n, arg_min(p.file_name, p.last_modified) from " ~ tmp ~ "headers join " ~ tmp ~ "plan as p using (url) where not (" ~ strange ~ ") group by names order by 2 desc, 1").rows -%}
    {%- set m = _fi_match_header(fromjson(file[0]), h) -%}
    {%- set where = " where url in (select url from " ~ tmp ~ "headers where to_json(names)::varchar = " ~ _fi_str(file[0]) ~ ")" -%}
    {%- if m['error'] and not h['by_position'] -%}
      {%- do run_query("update " ~ tmp ~ "plan set reject = " ~ _fi_str(m['error']) ~ where) -%}
    {%- elif m['error'] -%}
      {%- do run_query("update " ~ tmp ~ "plan set layout = " ~ _fi_str('by position; ' ~ m['error']) ~ where) -%}
    {%- else -%}
      {%- set positions = m['map'][:width] -%}
      {%- set how = positions ~ m['copies'] | string -%}
      {%- set id = ids.get(how, ids | length) -%}
      {%- do ids.update({how: id}) -%}{%- do maps.update({id: positions}) -%}{%- do copies.update({id: m['copies']}) -%}
      {%- do run_query("update " ~ tmp ~ "plan set map_id = " ~ id ~ ", width = " ~ fromjson(file[0]) | length ~ ", layout = " ~ _fi_str(m['layout']) ~ where) -%}
      {%- if m['tell'] and m['layout'] not in told['layouts'] and told['layouts'] | length >= 5 -%}
        {%- do told['more'].update({m['layout']: told['more'].get(m['layout'], 0) + file[1] | int}) -%}
        {%- for name in m['extra'] if name not in told['extra'] -%}{%- do told['extra'].append(name) -%}{%- endfor -%}
        {%- for name in m['missing'] if name not in told['missing'] -%}{%- do told['missing'].append(name) -%}{%- endfor -%}
      {%- elif m['tell'] and m['layout'] not in told['layouts'] -%}
        {%- do told['layouts'].append(m['layout']) -%}
        {%- do told['shown'].extend(m['extra']) -%}
        {{ log(model.name ~ ": " ~ ("WARNING: " if m['extra'] else "") ~ "header of " ~ file[2] ~ " (" ~ file[1] ~ " file(s) in this batch): " ~ m['layout'] ~ (". Extra columns are not loaded; add them to the model or to header_ignore" if m['extra'] else "")
             ~ (". Missing columns are NULL" if m['missing'] else ""), info=True) }}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}
  {%- for at, note in notes.items() -%}
    {%- do run_query("update " ~ tmp ~ "plan as p set layout = p.layout || " ~ _fi_str('; ' ~ note) ~ " from " ~ tmp ~ "found as f where f.url = p.url and f.header_line = " ~ at ~ " and p.reject is null") -%}
    {%- set n = run_query("select count(*), arg_min(file_name, last_modified) from " ~ tmp ~ "plan join " ~ tmp ~ "found using (url) where header_line = " ~ at).rows[0] -%}
    {%- set above = run_query("select count(*), sum(rows_above), arg_min(file_name, last_modified) from " ~ tmp ~ "plan join " ~ tmp ~ "found using (url) where header_line = " ~ at ~ " and rows_above > 0 and reject is null").rows[0] -%}
    {%- if above[0] | int -%}
      {{ log(model.name ~ ": WARNING: " ~ above[0] ~ " file(s), for example " ~ above[2] ~ ", have " ~ above[1] ~ " line(s) above the header that look like rows of a small table. They are not loaded", info=True) }}
    {%- endif -%}
    {{ log(model.name ~ ": " ~ n[0] ~ " file(s), for example " ~ n[1] ~ ", have " ~ ("their " if at else "") ~ note ~ ("" if at else "; read as headerless_layout, first line included"), info=True) }}
  {%- endfor -%}
  {%- if h['rows'] -%}
    {#- Only the exact parser knows how many fields a row has. -#}
    {%- do run_query("update " ~ tmp ~ "plan set reject = 'row_layouts needs the text of the file, which is not read for compressed files and files over exact_parser_max_mb' where batch = " ~ batch ~ " and parser = 'large' and reject is null") -%}
  {%- endif -%}
  {%- do run_query("update " ~ tmp ~ "plan set parser = null where batch = " ~ batch ~ " and reject is not null; drop table " ~ tmp ~ "headers; drop table " ~ tmp ~ "tops; drop table if exists " ~ tmp ~ "found") -%}
  {{ return({'maps': maps, 'copies': copies}) }}
{%- endmacro %}

{# Which parser a CSV file needs, as an expression over body (NULL: not valid UTF-8). DuckDB's reader
   is many times faster than the exact parser but, on irregular files, silently merges or drops rows
   or gives up. So a file goes to it only when both are sure to agree: every quoted string is a whole
   field, no unquoted field has a quote, line ends are uniform and no line is blank (at the end of
   the file they are harmless).

   One regular expression describes such a file from start to end. It is written so that each
   character allows only one reading, which lets RE2 check it in one pass (hundreds of MB per second
   per core) and stop at the first surprise. Keep it that way: an ambiguous pattern ran for minutes.

   With trim, once DuckDB has parsed a file quoted and unquoted fields look the same, but only unquoted
   ones are trimmed. So: 'fast' = nothing to trim; 'fast_trim' = trim everything, as no quoted field
   has blanks at its ends; a file with both kinds goes to the exact parser.

   columns: an expression for the number of fields of the file's header, if columns are matched by
   name. Then every row must have that many: DuckDB's reader doesn't say how wide a row was. #}
{% macro _fi_classify_csv(f, columns=none) -%}
  {%- set d = _fi_rx(f['delimiter']) -%}
  {%- set q = _fi_rx(f['quote']) if f['quote'] else '' -%}
  {%- set ch = '[^' ~ q ~ d ~ '\\r\\n]' -%}
  {%- set any_quoted = q ~ '(?:[^' ~ q ~ ']|' ~ q ~ q ~ ')*' ~ q ~ '|' if q else '' -%}
{#- The skipped lines too must be whole records, or blank: DuckDB's reader reads them with the rest (see
      _fi_drop_top). A quote that one of them opens would reach into the data. -#}
  {%- set top = '(?:' ~ (q ~ '(?:[^' ~ q ~ '\\r\\n]|' ~ q ~ q ~ ')*' ~ q ~ '|' if q else '') ~ '[^' ~ q ~ d ~ '\\r\\n]*)' -%}
  {%- set head = '\\x{FEFF}?(?:' ~ top ~ '(?:' ~ d ~ top ~ ')*@NL@){' ~ f['skip'] ~ '}' if f['skip'] else '' -%}
  {%- if f['trim'] -%}
    {%- set ink = '[^' ~ q ~ d ~ '\\r\\n ]' -%}
    {%- set full_quoted = q ~ '(?:(?:[^' ~ q ~ ' ]|' ~ q ~ q ~ ')(?: *(?:[^' ~ q ~ ' ]|' ~ q ~ q ~ '))*)?' ~ q ~ '|' if q else '' -%}
    {#- A blank unquoted field is NULL to the exact parser: the same only if '' is NULL. -#}
    {%- set fields = [('fast', any_quoted ~ ink ~ '(?: *' ~ ink ~ ')*'),
                      ('fast_trim', full_quoted ~ (ch ~ '+' if '' in f['null_if'] else ' *' ~ ink ~ ch ~ '*'))] -%}
  {%- else -%}
    {%- set fields = [('fast', any_quoted ~ ch ~ '+')] -%}
  {%- endif -%}
  {%- set whens = [] -%}
  {%- for parser, field in fields -%}
    {%- set record = '(?:(?:' ~ field ~ ')(?:' ~ d ~ '(?:' ~ field ~ ')?)*|(?:' ~ d ~ '(?:' ~ field ~ ')?)+)' -%}
    {%- if columns -%}{%- set record = '(?:(?:' ~ field ~ ')?(?:' ~ d ~ '(?:' ~ field ~ ')?){@N@})' -%}{%- endif -%}
    {%- set tests = [] -%}
    {%- for nl in ['\\n', '\\r\\n'] -%}
      {%- set file = _fi_str(head | replace('@NL@', nl) ~ '(?:' ~ record ~ nl ~ ')*(?:' ~ record ~ ')?(?:' ~ nl ~ ')*') -%}
      {%- do tests.append("regexp_full_match(body, " ~ ("replace(" ~ file ~ ", '@N@', (" ~ columns ~ " - 1)::varchar)" if columns else file) ~ ")") -%}
    {%- endfor -%}
    {#- Those blanks (see open_end below) can't be told from others once DuckDB has parsed the file. -#}
    {%- do whens.append("when " ~ ("not contains(body, ' ' || chr(13) || chr(10)) and not ends_with(body, ' ' || chr(13)) and " if parser == 'fast_trim' else '')
          ~ "(" ~ tests | join(' or ') ~ ") then '" ~ parser ~ "'") -%}
  {%- endfor -%}
  {{ return("case when body is null then 'exact'" ~ (" when contains(body, '\\') then 'exact'" if f['escape'] else '')
       ~ (" when " ~ columns ~ " not between 2 and 1001 then 'exact'" if columns else '') ~ " " ~ whens | join(' ') ~ " else 'exact' end") }}
{%- endmacro %}

{# Text of a file that is not valid UTF-8, which is all DuckDB decodes: ISO-8859-1 is converted; in
   UTF-8 each broken sequence (a lead byte with the following bytes that fit it, or any other byte)
   becomes one U+FFFD (replace_invalid_characters) or U+10FFFF, a mark that makes the exact parser
   reject the row. Works on the hex form, so it is slow. #}
{% macro _fi_convert_text(f) -%}
  {%- if f['latin1'] -%}
    decode(from_hex(array_to_string(list_transform(regexp_extract_all(hex(content), '(?:[0-7].)+|..'),
      lambda h: case when h[1] <= '7' then h when h[1] <= 'B' then 'C2' || h else 'C3' || translate(h[1], 'CDEF', '89AB') || h[2] end), '')))
  {%- else -%}
    decode(from_hex(array_to_string(list_transform(regexp_extract_all(hex(content),
        '(?:[0-7].)+|(?:C[2-9A-F]|D.)[89AB].|E0[AB].[89AB].|E[1-9A-CEF][89AB].[89AB].|ED[89].[89AB].|F0[9AB].[89AB].[89AB].|F[1-3][89AB].[89AB].[89AB].|F48.[89AB].[89AB].'
        || '|E0[AB].|E[1-9A-CEF][89AB].|ED[89].|F0[9AB].(?:[89AB].)?|F[1-3][89AB].(?:[89AB].)?|F48.(?:[89AB].)?|..'),
        lambda h: case when h[1] > '7' and length(h) < case h[1] when 'F' then 8 when 'E' then 6 else 4 end then '{{ 'EFBFBD' if f['replace'] else 'F48FBFBF' }}' else h end), '')))
  {%- endif -%}
{%- endmacro %}

{% macro _fi_text(f) -%}
  {#- CASE, not coalesce: DuckDB would run the slow conversion for every file. -#}
  {{ return(_fi_convert_text(f) if f['latin1'] else "case when try(decode(content)) is null then " ~ _fi_convert_text(f) ~ " else try(decode(content)) end") }}
{%- endmacro %}

{# Leave out files replaced since the listing: the ledger would record the old version for the new one's
   rows, and the next run would load them again. That run finds the new version by itself. Called once per
   batch, after the last read: a file that is then still the listed version was that version in every read
   before. (Not if it was replaced by one of the same size within the same second: nothing shows that.)
   Few files are asked for one by one, many by listing the location again, which takes one request per 1000. #}
{% macro _fi_skip_changed(tmp, batch, slices) -%}
  {%- set files = "select url, size from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser is not null" -%}
  {%- set n = run_query("select count(*) from (" ~ files ~ ")").rows[0][0] | int -%}
  {%- if not n -%}{{ return('') }}{%- endif -%}
  {%- if n <= 1000 -%}
    {%- set k = [slices, n] | min -%}
    {%- do run_query(_fi_slices_sql(files, k)) -%}
    {%- set reads = [] -%}
    {%- for i in range(1, k + 1) -%}{%- do reads.append("select filename as url, size, last_modified from read_blob(getvariable('fi_slices')[" ~ i ~ "])") -%}{%- endfor -%}
    {%- set found = reads | join(' union all ') -%}
  {%- else -%}
    {%- set found = "select distinct filename as url, size, last_modified from read_blob(getvariable('fi_globs'), allow_empty = true)" -%}
  {%- endif -%}
  {%- set changed = run_query("select p.url, p.file_name from " ~ tmp ~ "plan as p join (select url, size, last_modified at time zone 'UTC' as at from (" ~ found ~ ")) as f on f.url = p.url
        where p.batch = " ~ batch ~ " and (f.size <> p.size or date_trunc('second', f.at) <> date_trunc('second', p.last_modified)
          or f.at <> p.last_modified and f.at <> date_trunc('second', f.at) and p.last_modified <> date_trunc('second', p.last_modified))").rows -%}
  {%- for file in changed -%}
    {{ log(model.name ~ ": " ~ file[1] ~ " changed since it was listed; the next run loads it", info=True) }}
    {%- do run_query("delete from " ~ tmp ~ "plan where url = " ~ _fi_str(file[0])) -%}
  {%- endfor -%}
{%- endmacro %}

{% macro _fi_slices_sql(files, k) -%}
  {{ return("set variable fi_slices = (select list(l order by s) from (select s, list(" ~ _fi_open('url') ~ ") as l from (select url, (row_number() over (order by size desc, url) - 1) % " ~ k ~ " as s from (" ~ files ~ ")) group by s))") }}
{%- endmacro %}

{# Why DuckDB's reader gave up on a file, without anything of the file. #}
{% macro _fi_reason(error) -%}
  {%- set line = modules.re.search('CSV Error on Line: ([0-9]+)', error) -%}
  {%- if 'No files found that match' in error -%}{{ return('the file was listed, but the server did not find it when it was read') }}
  {%- elif 'Malformed JSON' in error -%}{{ return('malformed JSON') }}
  {%- elif 'state machine' in error -%}{{ return("the server's CSV reader can't read the file: some of its lines end in LF, others in CRLF or CR, or it has irregular quotes. Make the line ends the same, or send it uncompressed and smaller than exact_parser_max_mb") }}
  {%- elif 'Maximum line size' in error -%}{{ return('a record, or the text after a quote that is never closed, is longer than the server reads at once (32 MB, JSON 128 MB)') }}
  {%- elif line -%}{{ return("the server's CSV reader can't read the file: it stops at line " ~ line.group(1)) }}
  {%- elif 'is not latin-1 encoded' in error -%}{{ return("the file has bytes from 0x80 to 0x9F, which are no characters in ISO-8859-1; it is probably Windows-1252. Send it as UTF-8, or uncompressed and smaller than exact_parser_max_mb") }}
  {%- elif 'compression type is not supported' in error -%}{{ return("the server can't read this kind of compression; use gzip or zstd") }}
  {%- elif 'IO Error' in error -%}{{ return("the server can't unpack the compressed file: it is damaged or cut short, or written in a way that the server doesn't know") }}
  {%- endif -%}
  {{ return("the server can't read the file") }}
{%- endmacro %}

{# Run read_sql, which reads the files of the plan that fit a condition from the variable fi_files. DuckDB's readers
   fail as a whole if they can't read one of their files. With skip_row that file is found by halving the
   list, and rejected; the others are read. read_sql can run several times. Returns whether a file was read. #}
{% macro _fi_read_files(tmp, files, read_sql, skip_errors) -%}
  {%- set file_list = "set variable fi_files = (select list(" ~ _fi_open('url') ~ " order by last_modified, url) from " ~ tmp ~ "plan where " ~ files ~ ")" -%}
  {%- set mine = "select url from " ~ tmp ~ "plan where " ~ files ~ " order by last_modified, url" -%}
  {%- set urls = run_query(mine).rows | map(attribute=0) | list -%}
  {%- if not urls -%}{{ return(false) }}{%- endif -%}
  {%- do run_query(file_list) -%}
  {%- if not skip_errors -%}{%- do run_query(read_sql) -%}{{ return(true) }}{%- endif -%}
  {%- set error = adapter.run_file_read(sql=read_sql) -%}
  {%- if error is none -%}{{ return(true) }}{%- endif -%}
  {%- set bad = [[urls[0], error]] if urls | length == 1 else _fi_bad_files(urls[:urls | length // 2], read_sql) + _fi_bad_files(urls[urls | length // 2:], read_sql) -%}
  {%- for file in bad -%}
    {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = " ~ _fi_str(_fi_reason(file[1])) ~ " where url = " ~ _fi_str(file[0])) -%}
  {%- endfor -%}
  {%- if bad | length == urls | length -%}{{ return(false) }}{%- endif -%}
  {%- do run_query(file_list) -%}
  {%- do run_query(read_sql) -%}
  {{ return(true) }}
{%- endmacro %}

{% macro _fi_bad_files(urls, read_sql) -%}
  {%- set list = [] -%}{%- for url in urls -%}{%- do list.append(_fi_str(modules.re.sub('([\\[*?])', '[\\1]', url))) -%}{%- endfor -%}
  {%- do run_query("set variable fi_files = [" ~ list | join(', ') ~ "]") -%}
  {%- set error = adapter.run_file_read(sql=read_sql) -%}
  {%- if error is none -%}{{ return([]) }}{%- endif -%}
  {%- if urls | length == 1 -%}{{ return([[urls[0], error]]) }}{%- endif -%}
  {{ return(_fi_bad_files(urls[:urls | length // 2], read_sql) + _fi_bad_files(urls[urls | length // 2:], read_sql)) }}
{%- endmacro %}

{% macro _fi_drop_sql(tmp, tables) -%}
  {%- set drops = [] -%}{%- for t in tables -%}{%- do drops.append("drop table if exists " ~ tmp ~ t) -%}{%- endfor -%}
  {{ return(drops | join('; ')) }}
{%- endmacro %}

{# (url, parser, body, size, last_modified, and header if asked for) of some of a batch's files. files: a query for url and size.
   For a file that goes to DuckDB's reader, also records: how many it must find there.
   For CSV (f), also bad_top: why nobody knows which lines to skip, for example because one has a CR that
   doesn't end it. If the columns are matched by name, a header that spans lines is made one line first.
   - A UNION ALL of slices, because one read_blob call hands all its files to a single thread.
   - GROUP BY, although url is unique: CREATE TABLE AS keeps the order of its input, and for a UNION of
     table functions DuckDB does that by reading one file after another (25 times slower). #}
{% macro _fi_read_text(into, files, count, slices, body, parser, keep_body, header=none, columns=none, f=none, grammar=none, by_name=none) -%}
  {%- set csv = f and f['type'] == 'csv' -%}
  {%- set k = [slices, count] | min -%}
  {%- do run_query(_fi_slices_sql(files, k)) -%}
  {#- Line ends that are all CR, as on very old Macs, become LF. DuckDB's reader would see the CRs, so 'exact'. -#}
  {%- set lf = "select * replace (case when cr then replace(body, chr(13), chr(10)) else body end as body) from (select *, case when contains(body, chr(10)) then false else coalesce(contains(body, chr(13)), false) end as cr from (%s))" if csv else "%s" -%}
  {%- set fold = by_name and f['quote'] -%}
  {%- if fold -%}
    {%- set long = _fi_long_header(f, grammar) -%}
    {%- set lf = "select * replace (case when long_header is not null then " ~ long['above'] ~ " || " ~ long['below'] ~ " else body end as body) from (select *, " ~ long['record'] ~ " as long_header from (" ~ lf ~ "))" -%}
  {%- endif -%}
  {%- set parser = "case when cr " ~ ("or long_header is not null " if fold else "") ~ "then 'exact' else " ~ parser ~ " end" if csv else parser -%}
  {%- set skipped = "regexp_extract(body, " ~ _fi_str('^(?:[^\n]*(?:\n|$)){' ~ (f['skip'] - 1) ~ '}') ~ ")" if csv and f['skip'] else none -%}
  {%- set bad_top = "case when regexp_matches(" ~ skipped ~ ", '\\r[^\\n]')" ~ " or regexp_matches(" ~ _fi_header_line(f) ~ ", '\\r[^\\n]') and not regexp_full_match(ltrim(" ~ _fi_header_line(f) ~ ", chr(65279)), " ~ _fi_str(grammar['lines']) ~ ") then 'the header, or a line above it, contains a carriage return: some lines of the file end in CR, others in LF' else "
        ~ _fi_skip_error(f, grammar, f['skip'] - 1 if by_name else f['skip'], by_name) ~ " end" if skipped and grammar else "null::varchar" -%}
  {#- A regular file has blank lines only at its end, and no quotes outside quoted fields. -#}
  {%- set records = "null::bigint" -%}
  {%- if csv -%}
    {#- All line ends, less those inside quotes (in every second piece between quotes), less those at the end of the
        file, plus 1. rtrim, or a regular expression, over a whole file takes longer than reading it. -#}
    {%- set crlf = "chr(13) || chr(10)" -%}
    {%- set count = "strlen(%s) - strlen(replace(%s, chr(10), ''))" -%}
    {%- set quoted = " - coalesce(list_sum(list_transform(list_filter(string_split(body, " ~ _fi_str(f['quote']) ~ ")[2:-:2], lambda x: contains(x, chr(10))), lambda x: " ~ count | replace('%s', 'x') ~ ")), 0)" if f['quote'] else "" -%}
    {%- set at_end = "case when not ends_with(body, chr(10)) then 0 when ends_with(body, chr(10) || chr(10)) or ends_with(body, chr(10) || " ~ crlf ~ ") then " ~ count | replace('%s', 'body') ~ " - (" ~ count | replace('%s', "rtrim(body, " ~ crlf ~ ")") ~ ") else 1 end" -%}
    {%- set blank = "(body in ('', chr(10), " ~ crlf ~ ") or starts_with(body, chr(10)) and rtrim(body, chr(10)) = '' or starts_with(body, " ~ crlf ~ ") and rtrim(body, " ~ crlf ~ ") = '')" -%}
    {%- set records = "case when parser in ('fast', 'fast_trim') then greatest(0, case when " ~ blank ~ " then 0 else " ~ count | replace('%s', 'body') ~ quoted ~ " - (" ~ at_end ~ ") + 1 end - " ~ f['skip'] ~ ") end" -%}
  {%- endif -%}
  {%- set reads = [] -%}
  {%- for i in range(1, k + 1) -%}{%- do reads.append("select filename as url, hex(content[1:4]) as magic, " ~ body ~ " as body, octet_length(content) as size, last_modified from read_blob(getvariable('fi_slices')[" ~ i ~ "])") -%}{%- endfor -%}
  {%- do run_query(into ~ " select url, any_value(parser) as parser, any_value(case when parser in (" ~ keep_body ~ ") then body end) as body, any_value(size) as size, any_value(last_modified) as last_modified, any_value(" ~ _fi_not_text() ~ ") as not_text" ~ (", any_value(header) as header" if header else '') ~ (", any_value(bad_top) as bad_top, any_value(" ~ _fi_top_rows(f) ~ ") as top, any_value(" ~ records ~ ") as records" if csv else '') ~ " from (select *, " ~ (bad_top ~ " as bad_top, " if csv else '') ~ (header ~ " as header, " ~ columns ~ " as header_width, " if header else '') ~ parser ~ " as parser from ("
        ~ lf | replace('%s', reads | join(' union all ')) ~ ")) group by url") -%}
{%- endmacro %}

{# How many of the skipped lines are not blank: that many rows DuckDB's reader finds above the data. #}
{% macro _fi_top_rows(f) -%}
  {%- if not f['skip'] -%}{{ return("0") }}{%- endif -%}
  {{ return("len(list_filter(string_split(regexp_extract(body, " ~ _fi_str('^(?:[^\\n]*(?:\\n|$)){' ~ f['skip'] ~ '}') ~ "), chr(10)), lambda x: rtrim(ltrim(x, chr(65279)), chr(13)) <> ''))") }}
{%- endmacro %}

{# Take the rows above the data out of a table that DuckDB's reader has just filled. Its own option for that,
   skip, is not used: it reads quotes in the skipped lines, and one that stays open there made it leave out
   hundreds of good rows at the start of the data without a word. #}
{% macro _fi_drop_top(tmp, table, f) -%}
  {%- if f['skip'] -%}
    {%- do run_query("delete from " ~ tmp ~ table ~ " as r using (select url, min(rowid) as first_rid from " ~ tmp ~ table ~ " group by url) as b, " ~ tmp ~ "plan as p where b.url = r.url and p.url = r.url and r.rowid < b.first_rid + p.top") -%}
  {%- endif -%}
{%- endmacro %}

{# SQL value of one raw field text in the exact parser. #}
{% macro _fi_field_value(x, f, keep_end=none) -%}
  {%- set t = "trim(" ~ x ~ ", ' ')" if f['trim'] else x -%}
  {%- if f['trim'] and keep_end -%}{%- set t = "case when " ~ keep_end ~ " then ltrim(" ~ x ~ ", ' ') else " ~ t ~ " end" -%}{%- endif -%}
  {%- set plain = t -%}
  {%- if f['escape'] -%}
    {%- set u = "replace(" ~ t ~ ", '\\\\', chr(1))" -%}
    {%- set u = "replace(replace(replace(" ~ u ~ ", '\\t', chr(9)), '\\n', chr(10)), '\\r', chr(13))" -%}
    {%- set plain = "case when contains(" ~ t ~ ", '\\') and " ~ t ~ " <> '\\N' then replace(replace(" ~ u ~ ", '\\', ''), chr(1), '\\') else " ~ t ~ " end" -%}
  {%- endif -%}
  {%- set v = "case when " ~ t ~ " = '' then null else " ~ plain ~ " end" -%}
  {%- if f['quote'] -%}
    {%- set q = _fi_str(f['quote']) -%}
    {%- set v = "case when " ~ t ~ " = '' then null when starts_with(" ~ t ~ ", " ~ q ~ ") then replace(substr(" ~ t ~ ", 2, length(" ~ t ~ ") - 2), "
          ~ _fi_str(f['quote'] ~ f['quote']) ~ ", " ~ q ~ ") else " ~ plain ~ " end" -%}
  {%- endif -%}
  {{ return(_fi_null_if(v, f)) }}
{%- endmacro %}

{% macro _fi_null_if(v, f) -%}
  {%- set ns = namespace(v=v) -%}
  {%- for n in f['null_if'] -%}{%- set ns.v = 'nullif(' ~ ns.v ~ ', ' ~ _fi_str(n) ~ ')' -%}{%- endfor -%}
  {{ return(ns.v) }}
{%- endmacro %}

{# ---------------------------------------------------------------- compressed files ------ #}

{# The names of files that DuckDB's readers unpack, as a pattern. #}
{% macro _fi_packed(kinds='gz|zst|bz2') -%}{{ return('[.](' ~ kinds ~ ')$') }}{%- endmacro %}

{# Why a file can't be read as text, or NULL, from its first bytes: it is compressed under a name that doesn't say
   so, or UTF-16. body: its text, NULL if it isn't UTF-8. UTF-16 has a mark at the start, or else a NUL next to its
   first character or first line end. #}
{% macro _fi_not_text() -%}
  {%- set packed = " and its name doesn''t end in %s, so it was not unpacked; rename the file'" -%}
  {{ return("case when starts_with(magic, '1F8B') then 'the file is compressed with gzip" ~ packed | replace('%s', '.gz') ~ " when magic = '28B52FFD' then 'the file is compressed with zstd" ~ packed | replace('%s', '.zst')
        ~ " when magic in ('504B0304', '504B0506') then 'the file is a zip archive or an Excel workbook, not text' when magic in ('425A6839', 'FD377A58') or starts_with(magic, '1F9D') then 'the file is compressed in a way that the server can''t read; use gzip or zstd'
        when magic[1:4] in ('FFFE', 'FEFF') or (magic[1:2] = '00') <> (magic[3:4] = '00') or regexp_matches(body, '^[^\\n]*\\n\\x00') then " ~ _fi_utf16() ~ " end") }}
{%- endmacro %}

{% macro _fi_utf16() -%}{{ return("'the file is UTF-16, which can''t be read; save it as UTF-8'") }}{%- endmacro %}

{# Larger files are read without the checks below, in bytes. They take the whole file as one value, up to 4 GB is
   possible, and several times its size in memory. #}
{% macro _fi_max_packed() -%}{{ return(1000000000) }}{%- endmacro %}

{# DuckDB's zstd reader takes the end of a file for the end of its data: of a file that was cut short it gives
   the first part, without an error. So walk through the blocks of each .zst file from its bytes (RFC 8878,
   section 3.1): the last frame must have its last block, and nothing may follow it. For .gz files, whose reader does
   notice that, only the length of the text is noted, which the end of the file has; see _fi_check_length.
     s     where in the file the walk is (bytes) * 8 + what is there: 0 a frame, 1 a block, 2 a block of a frame with
           a checksum; or why the walk ended: -1 no zstd, -2 cut short, -3 something after the end, -4 damaged
     l     the file in hexadecimal, in pieces of 500 bytes: to take a part of a long text or blob copies all of it #}
{% macro _fi_check_packed(tmp, batch, slices) -%}
  {%- do run_query("drop table if exists " ~ tmp ~ "packed") -%}
  {%- set files = "select url, size from " ~ tmp ~ "plan where batch = " ~ batch ~ " and reject is null and regexp_matches(url, " ~ _fi_str(_fi_packed('gz|zst')) ~ ")" -%}
  {%- set big = run_query("select count(*), min(url) from (" ~ files ~ ") where size > " ~ _fi_max_packed()).rows[0] -%}
  {%- if big[0] | int -%}
    {{ log(model.name ~ ": WARNING: " ~ big[0] ~ " compressed file(s) over " ~ _fi_max_packed() // 1000000 ~ " MB, for example " ~ big[1] ~ ", are read without checking that they are complete", info=True) }}
  {%- endif -%}
  {%- set files = files ~ " and size <= " ~ _fi_max_packed() -%}
  {%- set count = run_query("select count(*) from (" ~ files ~ ")").rows[0][0] | int -%}
  {%- if not count -%}{{ return(false) }}{%- endif -%}
  {%- set k = [slices, count] | min -%}
  {%- do run_query(_fi_slices_sql(files, k)) -%}
  {%- set reads = [] -%}
  {%- for i in range(1, k + 1) -%}{%- do reads.append("select filename as url, octet_length(content) as n, hex(content[1:2]) as magic, case when ends_with(filename, '.gz') then hex(content[-4:]) end as tail, case when ends_with(filename, '.zst') then regexp_extract_all(hex(content), '[0-9A-F]{1,1000}') end as l from read_blob(getvariable('fi_slices')[" ~ i ~ "])") -%}{%- endfor -%}
  {%- set little = "('0x' || %s[7:8] || %s[5:6] || %s[3:4] || %s[1:2])::bigint" -%}
  {%- do run_query("create temp table " ~ tmp ~ "packed as select url, any_value(n) as n, any_value(magic) as magic, any_value(" ~ little | replace('%s', 'tail') ~ ") as text_size, any_value(l) as l, 0::bigint as s from (" ~ reads | join(' union all ') ~ ") group by url;
        update " ~ tmp ~ "plan as p set reject = 'the name of the file ends in .gz, but it is not compressed with gzip' from " ~ tmp ~ "packed as z where z.url = p.url and ends_with(p.url, '.gz') and z.magic <> '1F8B'") -%}
  {%- set at = "(s >> 3)" -%}
  {%- set window = "substr(coalesce(l[" ~ at ~ " // 500 + 1], '') || coalesce(l[" ~ at ~ " // 500 + 2], ''), " ~ at ~ " % 500 * 2 + 1, 36)" -%}
  {%- set block = "('0x' || w[5:6] || w[3:4] || w[1:2])::bigint" -%}
  {%- set flags = "('0x' || w[9:10])::bigint" -%}
  {%- set long = "('0x' || w[15:16] || w[13:14] || w[11:12] || w[9:10])::bigint" -%}
  {%- set after = "case when (b >> 1) & 3 = 3 then -4 when " ~ at ~ " + 3 + case when (b >> 1) & 3 = 1 then 1 else b >> 3 end + (b & 1) * 4 * ((s & 7) - 1) > n then -2
        else ((" ~ at ~ " + 3 + case when (b >> 1) & 3 = 1 then 1 else b >> 3 end + (b & 1) * 4 * ((s & 7) - 1)) << 3) + case when b & 1 = 1 then 0 else s & 7 end end" -%}
  {%- set header = "5 + case when (d >> 5) & 1 = 1 then 0 else 1 end + [0, 1, 2, 4][(d & 3) + 1] + case d >> 6 when 0 then (d >> 5) & 1 when 1 then 2 when 2 then 4 else 8 end" -%}
  {%- set step = "case when s < 0 or s = n << 3 then s
        when s & 7 > 0 then case when n - " ~ at ~ " < 3 then -2 else list_transform([" ~ block ~ "], lambda b: " ~ after ~ ")[1] end
        when w[1:8] = '28B52FFD' then case when n - " ~ at ~ " < 5 then -2 else list_transform([" ~ flags ~ "], lambda d: case when " ~ at ~ " + " ~ header ~ " > n then -2 else ((" ~ at ~ " + " ~ header ~ ") << 3) + 1 + ((d >> 2) & 1) end)[1] end
        when w[1:1] = '5' and w[3:8] = '2A4D18' then case when n - " ~ at ~ " < 8 then -2 when " ~ at ~ " + 8 + " ~ long ~ " > n then -2 else (" ~ at ~ " + 8 + " ~ long ~ ") << 3 end
        when s = 0 then -1 else -3 end" -%}
  {%- set ns = namespace(steps=1, left=run_query("select count(*) from " ~ tmp ~ "packed where l is not null").rows[0][0] | int) -%}
  {%- for _ in range(100000) if ns.left -%}
    {#- As many steps at once as the file may have blocks (at most 128 KB of text each), then more. -#}
    {%- do run_query("update " ~ tmp ~ "packed set s = list_reduce(range(0::bigint, least(20000, (n // 5000 + 5) * " ~ ns.steps ~ ")), lambda s, i: list_transform([" ~ window ~ "], lambda w: " ~ step ~ ")[1], s) where l is not null and s >= 0 and s <> n << 3") -%}
    {%- set ns.steps = [ns.steps * 2, 4096] | min -%}
    {%- set ns.left = run_query("select count(*) from " ~ tmp ~ "packed where l is not null and s >= 0 and s <> n << 3").rows[0][0] | int -%}
  {%- endfor -%}
  {%- do run_query("update " ~ tmp ~ "plan as p set reject = case z.s when -1 then 'the name of the file ends in .zst, but it is not compressed with zstd' when -2 then 'the compressed file is cut short: its zstd data has no end' when -3 then 'the compressed file has other bytes after the end of its zstd data' else 'the compressed file is damaged' end
        from " ~ tmp ~ "packed as z where z.url = p.url and z.l is not null and z.s <> z.n << 3; update " ~ tmp ~ "packed set l = null") -%}
  {{ return(true) }}
{%- endmacro %}

{# A .gz file ends with the length of its text (modulo 2^32), and DuckDB's reader doesn't compare it. The table
   lines says how long the text was that the reader gave: the lines, and one or two bytes for each line end.
   Where that doesn't fit, read it again with new_line = '\n': each CR and each LF then ends a line, so the length is exact.
   And if the file was put together from several, each part has its own length before the next one starts.
   Not checked: a file with lines that were left out because they are too long, or with a very long one that isn't UTF-8.
   (Reading it as latin-1 is no way out: the reader then refuses the bytes 80 to 9F.) #}
{% macro _fi_check_length(tmp, batch, f) -%}
  {%- set csv = f['type'] == 'csv' -%}
  {%- set lines = "select url, " ~ ("count(*)" if csv else "any_value(n)") ~ " as n, coalesce(sum(bytes), 0) as bytes from " ~ tmp ~ "lines group by url" -%}
  {#- The length of a rejected line. Its text can start with the line ends before it, and stops at 10000 characters. -#}
  {%- set rejected = "strlen(ltrim(csv_line, chr(13) || chr(10)))" -%}
  {%- set unread = "select file_path as url, count(*) as n, sum(size) as bytes, bool_and(invalid) as known from (select s.file_path, r.line, any_value(" ~ rejected ~ ") as size, bool_and(r.error_type::varchar = 'INVALID ENCODING') as invalid from %s as r join %i as s using (scan_id, file_id) group by all) group by 1" -%}
  {%- set doubtful = "select p.url, " ~ _fi_open('p.url') ~ " as name, z.text_size from " ~ tmp ~ "plan as p join " ~ tmp ~ "packed as z using (url) left join (" ~ lines ~ ") as l using (url) left join ("
        ~ (unread | replace('%s', tmp ~ 'unread_lines') | replace('%i', tmp ~ 'unread_lines_in') if csv else "select null::varchar as url, 0 as n, 0 as bytes, true as known where false") ~ ") as u using (url)
        where p.batch = " ~ batch ~ " and p.reject is null and z.text_size is not null and coalesce(u.known, true)
          and not (z.text_size - (coalesce(l.bytes, 0) + coalesce(u.bytes, 0)) % 4294967296 between coalesce(l.n, 0) + coalesce(u.n, 0) - 1 and coalesce(l.n, 0) + coalesce(u.n, 0)
                or z.text_size - (coalesce(l.bytes, 0) + coalesce(u.bytes, 0)) % 4294967296 between 2 * (coalesce(l.n, 0) + coalesce(u.n, 0)) - 2 and 2 * (coalesce(l.n, 0) + coalesce(u.n, 0)))" -%}
  {%- for file in run_query(doubtful).rows -%}
    {%- set read = run_query("select count(*) + coalesce(sum(" ~ ("length(line)" if f['latin1'] else "strlen(line)") ~ "), 0) from (" ~ _fi_lines_reader(f, _fi_str(file[1]), ", ignore_errors = true, store_rejects = true, rejects_table = '" ~ tmp ~ "ends', rejects_scan = '" ~ tmp ~ "ends_in', new_line = '\\n'") ~ ")").rows[0][0] | int -%}
    {%- set unread = run_query("select count(*) + coalesce(sum(size), 0), coalesce(max(shown), 0) >= 10000 from (select line, any_value(" ~ rejected ~ ") as size, max(strlen(csv_line)) as shown from " ~ tmp ~ "ends group by line)").rows[0] -%}
    {%- do run_query(_fi_drop_sql(tmp, ['ends', 'ends_in'])) -%}
    {%- set length = read + unread[0] | int -%}
    {#- Where another part may start: the first bytes of a gzip file, as programs write them. The four bytes
        before are the length of the part that ends there. -#}
    {%- set parts = run_query("select coalesce(sum(('0x' || t[7:8] || t[5:6] || t[3:4] || t[1:2])::bigint), 0) from (
          select lag(right(x, 8)) over w as t, x[1:14] as h, coalesce(sum(length(x)) over (order by i rows between unbounded preceding and 1 preceding), 0) % 2 = 0 as whole
          from (select unnest(string_split(x, '1F8B08')) as x, generate_subscripts(string_split(x, '1F8B08'), 1) as i from (select hex(content) as x from read_blob(" ~ _fi_str(file[1]) ~ "))) window w as (order by i))
          where whole and length(t) = 8 and regexp_matches(h, '^[01][0-9A-F]{9}0[0-4](0[0-9A-F]|FF)')").rows[0][0] | int -%}
    {%- set ns = namespace(ok=unread[1]) -%}
    {%- for total in [file[2] | int, file[2] | int + parts] -%}
      {#- One less if the last line has no end; three more for a mark at the start, which the lines don't have. -#}
      {%- if (length - total + 3) % 4294967296 in (0, 1, 3, 4) -%}{%- set ns.ok = true -%}{%- endif -%}
    {%- endfor -%}
    {%- if not ns.ok -%}
      {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = 'the text that the server got out of the compressed file is not as long as the end of the file says: the file is damaged, or the server can''t read all of it' where url = " ~ _fi_str(file[0])) -%}
    {%- endif -%}
  {%- endfor -%}
{%- endmacro %}

{# ---------------------------------------------------------------- one batch ------------- #}

{# DuckDB's own readers say nothing about some of what they skip. So the files they read unchecked
   (parser 'large' and 'json_stream') are first read once as plain lines: this fills the temp table lines, and
   unread_lines with the lines that are not UTF-8, which the reader leaves out but reports.
     CSV   ink: the line is not blank; odd: it is not a whole record by itself
     JSON  size: the characters of the file that are not blank #}
{% macro _fi_read_lines(tmp, batch, f, skip_errors) -%}
  {%- set len = "length(line)" if f['latin1'] else "strlen(line)" -%}
  {%- if f['type'] == 'json' -%}
    {%- set sql = "create or replace temp table " ~ tmp ~ "lines as select filename as url, " ~ _fi_ink('line') ~ " as size, count(*) as n, coalesce(sum(" ~ len ~ "), 0) as bytes from (" ~ _fi_lines_reader(f, "getvariable('fi_files')") ~ ") group by filename" -%}
    {{ return(_fi_read_files(tmp, "batch = " ~ batch ~ " and parser = 'json_stream'", sql, skip_errors)) }}
  {%- endif -%}
  {%- set sql = _fi_drop_sql(tmp, ['unread', 'unread_in']) ~ "; create or replace temp table " ~ tmp ~ "lines as select filename as url, line is not null as ink, " ~ ("line is not null and not regexp_full_match(line, " ~ _fi_large_record(f) ~ ")" if f['quote'] else "false") ~ " as odd, " ~ (_fi_str('(?:^|' ~ _fi_rx(f['delimiter']) ~ ')  +' ~ _fi_rx(f['quote'])) | replace("'(?:", "odd and regexp_matches(line, '(?:") ~ ")" if f['quote'] and f['trim'] else "false") ~ " as wide_open, "
        ~ ("case when contains(line, " ~ _fi_str(f['quote']) ~ ") then line end" if f['quote'] else "null::varchar") ~ " as line, " ~ len ~ " as bytes, starts_with(line, chr(0)) as nul, substr(line, 2, 1) = chr(0) as nul2, " ~ ("contains(line, '\\')" if f['escape'] else "false") ~ " as escapes from (" ~ _fi_lines_reader(f, "getvariable('fi_files')", _fi_reported(tmp)) ~ ")" -%}
  {%- set any = _fi_read_files(tmp, "batch = " ~ batch ~ " and parser = 'large'", sql, skip_errors) -%}
  {%- if any -%}
    {%- do run_query("create or replace temp table " ~ tmp ~ "unread_lines as from " ~ tmp ~ "unread; create or replace temp table " ~ tmp ~ "unread_lines_in as from " ~ tmp ~ "unread_in") -%}
  {%- endif -%}
  {{ return(any) }}
{%- endmacro %}

{# The longest record that DuckDB's CSV reader takes, in bytes. By default that is 2 MB, and it refused regular files
   that the exact parser loads. Always with a buffer of the same size: else the reader takes one of 16 times
   that for each compressed file, 2 GB for JSON. 32 MB is the buffer it has by default. A JSON document may be one
   line, so there as much as read_json_objects takes. #}
{% macro _fi_max_line(f) -%}{{ return('134217728' if f['type'] == 'json' else '32000000') }}{%- endmacro %}
{% macro _fi_line_size(f) -%}{{ return("max_line_size = " ~ _fi_max_line(f) ~ ", buffer_size = " ~ _fi_max_line(f)) }}{%- endmacro %}

{# Files (an SQL expression) as plain lines. more: other options of the reader. #}
{% macro _fi_lines_reader(f, files, more='', strict='false') -%}
  {{ return("select * from read_csv(" ~ files ~ ", auto_detect = false, header = false, delim = chr(31) || chr(30), quote = '', escape = '', columns = {'line': 'VARCHAR'}, strict_mode = " ~ strict ~ ", parallel = false, filename = true, hive_partitioning = false, " ~ _fi_line_size(f)
        ~ (", encoding = 'latin-1'" if f['latin1'] else '') ~ more ~ ")") }}
{%- endmacro %}

{% macro _fi_reported(tmp) -%}{{ return(", ignore_errors = true, store_rejects = true, rejects_table = '" ~ tmp ~ "unread', rejects_scan = '" ~ tmp ~ "unread_in'") }}{%- endmacro %}

{# How much text, blanks and byte order marks aside. #}
{% macro _fi_ink(x) -%}{{ return("coalesce(sum(length(translate(" ~ x ~ ", ' ' || chr(9) || chr(10) || chr(13) || chr(65279), ''))), 0)") }}{%- endmacro %}

{# A record that DuckDB's strict reader is sure to end where the line ends. To it, a quote after one blank opens
   a quoted field, and after several it is a character like any other. #}
{% macro _fi_large_record(f) -%}{{ return(_fi_str(_fi_grammar({'delimiter': f['delimiter'], 'quote': f['quote'], 'trim': true, 'lead': ' ?', 'escape': ''})['record'])) }}{%- endmacro %}

{# How many records the CSV files have that DuckDB's reader took unchecked (parser 'large', of one map_id, in the
   table that has their rows): plan.records, which the materialization compares with the rows.
   The reader says nothing when a quote is opened and never closed: with parallel = false, which files with
   line ends inside quotes need, it drops the rest of the file. (Without it, it reports the quote but fails on
   those files.) So records = lines - lines that continue a quoted value of a record. That leaves the last
   record, which must be whole. A file that fails is rejected as a whole, because nobody knows which of its
   rows are right. #}
{% macro _fi_count_records(tmp, batch, map_id, table, f, opts, columns, suffix, skip_errors) -%}
  {%- set mine = "batch = " ~ batch ~ " and parser = 'large' and map_id = " ~ map_id ~ " and reject is null" -%}
  {%- set quoted = f['quote'] -%}
  {%- set record = _fi_large_record(f) -%}
  {#- n: the number of a line in its file. -#}
  {%- set lined = "(select l.url, l.ink, l.odd, l.wide_open, l.line, l.rowid - b.first_rid + 1 as n from " ~ tmp ~ "lines as l join (select url, min(rowid) as first_rid from " ~ tmp ~ "lines group by url) as b using (url))" -%}
  {#- A line that isn't UTF-8 is not among them, but is reported. bad_end: it is the last one. -#}
  {%- set last = "coalesce(bad_line >= last_line + invalid and bad_line > " ~ f['skip'] ~ ", false)" -%}
  {%- set found = "(select * replace (lines + coalesce(invalid, 0) as lines, odd or invalid is not null as odd, case when " ~ last ~ " then not regexp_full_match(bad_text, " ~ record ~ ") else last_odd end as last_odd, case when " ~ last ~ " then bad_text else last_text end as last_text), " ~ last ~ " as bad_end from (select url, count(*) filter (ink and n > " ~ f['skip'] ~ ") as lines, coalesce(bool_or(odd and n > " ~ f['skip'] ~ "), false) as odd, arg_max(line, n) filter (ink) as last_text, coalesce(bool_or(wide_open), false) as wide_open, coalesce(max(n) filter (ink), 0) as last_line, coalesce(arg_max(odd and n > " ~ f['skip'] ~ ", n) filter (ink), false) as last_odd from " ~ lined ~ " group by url) left join (select s.file_path as url, count(distinct r.line) filter (r.line > " ~ f['skip'] ~ ") as invalid, max(r.line) as bad_line, trim(arg_max(r.csv_line, r.line), chr(13) || chr(10)) as bad_text from " ~ tmp ~ "unread_lines as r join " ~ tmp ~ "unread_lines_in as s using (scan_id, file_id) group by 1) using (url))" -%}
  {%- set rejected = "select s.file_path as url, r.line, regexp_extract(r.csv_line, '[^\\r\\n]*[\\r\\n]*$') as last_text from " ~ tmp ~ "rejects" ~ suffix ~ " as r join " ~ tmp ~ "scans" ~ suffix ~ " as s using (scan_id, file_id)" if skip_errors else "select null::varchar as url, null::bigint as line, null::varchar as last_text where false" -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "inside as select ''::varchar as url, 0::bigint as more, 0::bigint as ends where false") -%}
  {%- set odd = mine ~ " and url in (select url from " ~ found ~ " where odd)" -%}
  {%- if quoted and run_query("select 1 from " ~ tmp ~ "plan where " ~ odd ~ " limit 1").rows | length -%}
    {#- Lines inside the values of each row: ends counts them all, more those that are not blank. A row with a
        byte that isn't UTF-8, maybe in a column that the model doesn't read, is only here with its text. -#}
    {%- set text = "concat_ws('|', " ~ columns | join(', ') ~ ")" -%}
    {%- set count = "len(regexp_extract_all(%s, '(?:\\r\\n|\\r|\\n)(?:[^\\r\\n]|$)')), len(regexp_extract_all(%s, '\\r\\n|\\r|\\n'))" -%}
    {%- do _fi_read_files(tmp, odd, _fi_drop_sql(tmp, ['unread', 'unread_in']) ~ "; create or replace temp table " ~ tmp ~ "inside as select filename as url, " ~ count | replace('%s', text) | replace(', len(', ' as more, len(') ~ " as ends from read_csv(" ~ opts ~ _fi_reported(tmp) ~ ")", skip_errors) -%}
    {%- do run_query("insert into " ~ tmp ~ "inside select url, more, null from (select distinct s.file_path as url, r.line, " ~ count | replace('%s', "trim(r.csv_line, chr(13) || chr(10))") | replace(', len(', ' as more, len(') ~ " as ends from " ~ tmp ~ "unread as r join " ~ tmp ~ "unread_in as s using (scan_id, file_id) where r.error_type::varchar = 'INVALID ENCODING')") -%}
  {%- endif -%}
  {%- do run_query("update " ~ tmp ~ "plan as p set records = f.lines - coalesce(i.more, 0) from " ~ found ~ " as f left join (select url, sum(more) as more from " ~ tmp ~ "inside group by url) as i using (url) where f.url = p.url and p." ~ mine) -%}
  {#- A file with only a byte order mark or less has no line at all. -#}
  {%- do run_query("update " ~ tmp ~ "plan set records = 0 where " ~ mine ~ " and url not in (select url from " ~ tmp ~ "lines) and url not in (select url from " ~ tmp ~ table ~ ") and url not in (select file_path from " ~ tmp ~ "unread_lines_in join " ~ tmp ~ "unread_lines using (scan_id, file_id))") -%}
  {%- set doubtful = run_query("select p.url, f.last_line, coalesce(i.last_ends, 0), " ~ _fi_open('p.url') ~ ", f.bad_end, f.wide_open
        from " ~ tmp ~ "plan as p join " ~ found ~ " as f using (url)
        left join (select url, arg_max(ends, rowid) filter (ends is not null) as last_ends from " ~ tmp ~ "inside group by url) as i using (url)
        left join (select url, trim(arg_max(last_text, line), chr(13) || chr(10)) as last_text from (" ~ rejected ~ ") group by url) as j using (url)
        where " ~ mine ~ " and (f.wide_open or (f.last_odd or not f.bad_end and coalesce(i.last_ends, 0) > 0) and not coalesce(j.last_text = f.last_text, false))").rows if quoted else [] -%}
  {%- for file in doubtful -%}
    {%- set ns = namespace(reject=none) -%}
    {%- if file[5] -%}
      {%- set ns.reject = 'a quote after several blanks, which trim_space should skip but this parser cannot' ~ _fi_large_hint() -%}
    {%- elif file[4] or not run_query("select regexp_full_match(string_agg(coalesce(line, ''), chr(10) order by n), " ~ record ~ ") from (select line, row_number() over () as n from (" ~ _fi_lines_reader(f, _fi_str(file[3]), ', ignore_errors = true') ~ ")) where n between " ~ (file[1] | int - file[2] | int) ~ " and " ~ file[1]).rows[0][0] -%}
      {#- The last record isn't whole, and the reader didn't say so. (If it has several lines, the last
          one may look whole by itself.) -#}
      {%- set ns.reject = "a quote in the last record is never closed" ~ _fi_large_hint() -%}
    {%- endif -%}
    {%- if ns.reject -%}
      {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = " ~ _fi_str(ns.reject) ~ " where url = " ~ _fi_str(file[0])) -%}
    {%- endif -%}
  {%- endfor -%}
{%- endmacro %}

{% macro _fi_large_hint() -%}{{ return(". Correct the file, or send it uncompressed and smaller than exact_parser_max_mb: then only the bad row is rejected") }}{%- endmacro %}

{# The one check every file has to pass, whatever read it: as many records as the file has must have become
   rows, good or rejected. records was counted from the text of the file, not by the reader that made the
   rows; where nobody counted, the file fails. rejects: rows that DuckDB's reader rejected, or none. #}
{% macro _fi_check_records(tmp, batch, rejects) -%}
  {%- set hint = "case when p.parser = 'large' then " ~ _fi_str(_fi_large_hint()) ~ " else '' end" -%}
  {%- do run_query("update " ~ tmp ~ "plan as p set parser = null, reject = case when c.records is null then 'the server read the file, but could not account for all of its text' when c.n = 0 then 'the reader found no row in the file, though it has ' || c.records || ' line(s) that are not blank'
        when p.parser = 'large' and c.n < c.records then 'irregular quotes, probably one that is never closed: only ' || c.n || ' row(s) could be read, and ' || c.records - c.n || ' more line(s) would be lost' else 'the file has ' || c.records || ' record(s), but the reader returned ' || c.n end || " ~ hint ~ "
        from (select q.url, q.records, coalesce(o.n, 0)" ~ (" + coalesce(j.n, 0)" if rejects else "") ~ " as n from " ~ tmp ~ "plan as q left join (select __fi_file, count(*) as n from " ~ tmp ~ "out group by 1) as o on o.__fi_file = q.file_name"
        ~ (" left join (" ~ rejects ~ ") as j on j.url = q.url" if rejects else "") ~ " where q.batch = " ~ batch ~ " and q.reject is null) as c where c.url = p.url and c.n is distinct from c.records") -%}
  {%- do run_query("delete from " ~ tmp ~ "out where __fi_file in (select file_name from " ~ tmp ~ "plan where batch = " ~ batch ~ " and reject is not null)") -%}
{%- endmacro %}

{# Parse the files of a batch into temp tables. Returns the SELECT statements whose union is the
   stage (metadata_* columns, c1..cN, __fi_error). Row numbers come from the rowid of the temp
   tables: their insertion order is file order, and read_csv has no row number of its own. #}
{% macro _fi_read_batch(tmp, batch, f, grammar, width, json_paths, max_exact_bytes, min_fast_bytes, slices, skip_errors, h=none, told=none) -%}
  {%- set sources = [] -%}
  {%- set names = [] -%}{%- for i in range(1, width + 1) -%}{%- do names.append('c' ~ i) -%}{%- endfor -%}
  {%- set meta = "p.file_name as metadata_filename, %s as metadata_file_row_number, p.content_key as metadata_file_content_key, p.last_modified as metadata_file_last_modified, p.scan_time as metadata_start_scan_time" -%}
  {%- set no_files = "select null::varchar as metadata_filename, null::bigint as metadata_file_row_number, null::varchar as metadata_file_content_key, null::timestamp as metadata_file_last_modified, null::timestamptz as metadata_start_scan_time" -%}

  {%- set packed = _fi_check_packed(tmp, batch, slices) -%}

  {#- Small files are read whole and classified. The reader that then parses them finds them in DuckDB's
      cache of remote files. Compressed files are left to DuckDB's readers. -#}
  {%- set small = "batch = " ~ batch ~ " and reject is null and size <= " ~ max_exact_bytes ~ " and not regexp_matches(url, " ~ _fi_str(_fi_packed()) ~ ")" -%}
  {%- set counts = run_query("select count(*) filter (" ~ small ~ "), count(*) filter (batch = " ~ batch ~ " and reject is null and not (" ~ small ~ ")) from " ~ tmp ~ "plan").rows[0] -%}
  {%- set n_small = counts[0] | int -%}
  {%- set n_large = counts[1] | int -%}
  {%- if n_small -%}
    {%- set files = "select url, size from " ~ tmp ~ "plan where " ~ small -%}
    {%- set create = "create temp table " ~ tmp ~ "text as" -%}
    {%- set header = _fi_header_line(f) if h else none -%}
    {%- set columns = "len(" ~ _fi_header_fields(_fi_clean_header('header'), f, grammar) ~ ")" if h else none -%}
    {%- if f['type'] == 'json' -%}
      {%- set json_parser = "case when body is null then 'invalid' when json_valid(regexp_extract(body, '^\\s*([^\\n]*)', 1)) then 'json_lines' when json_valid(body) then 'json_document' when trim(body, chr(9) || chr(10) || chr(13) || ' ') = '' then 'json_lines' else 'json_stream' end" -%}
      {%- set parser = json_parser -%}
      {%- set keep = "'json_lines', 'json_document'" -%}
    {%- else -%}
      {#- DuckDB's reader costs a few ms per file whatever its size, so tiny files stay with the exact
          parser, which has their text already. -#}
      {%- set parser = "'exact'" if f['latin1'] else "case when length(body) < " ~ min_fast_bytes ~ " then 'exact' else " ~ _fi_classify_csv(f, 'header_width' if h else none) ~ " end" -%}
      {%- set keep = "'exact'" -%}
    {%- endif -%}
    {%- do _fi_read_text(create, files, n_small, slices, _fi_convert_text(f) if f['latin1'] else "try(decode(content))", parser, keep, header, columns, f, grammar, h is not none) -%}
    {%- set not_text = "update " ~ tmp ~ "plan as p set reject = t.not_text from " ~ tmp ~ "text as t where t.url = p.url and t.not_text is not null; delete from " ~ tmp ~ "text where not_text is not null" -%}
    {%- do run_query(not_text) -%}
    {%- if not f['latin1'] -%}
      {%- set invalid = "select url, size from " ~ tmp ~ "plan where url in (select url from " ~ tmp ~ "text where body is null and parser in ('exact', 'invalid'))" -%}
      {%- set n_invalid = run_query("select count(*) from (" ~ invalid ~ ")").rows[0][0] | int -%}
      {%- if n_invalid -%}
        {%- do _fi_read_text("create or replace temp table " ~ tmp ~ "converted as", invalid, n_invalid, slices, _fi_convert_text(f), json_parser if f['type'] == 'json' else "'exact'", keep, header, columns, f, grammar, h is not none) -%}
        {%- do run_query("delete from " ~ tmp ~ "text where url in (select url from " ~ tmp ~ "converted); insert into " ~ tmp ~ "text by name select * from " ~ tmp ~ "converted; drop table " ~ tmp ~ "converted; " ~ not_text) -%}
      {%- endif -%}
    {%- endif -%}
    {%- do run_query("update " ~ tmp ~ "plan as p set parser = t.parser" ~ (", records = t.records, top = t.top" if f['type'] == 'csv' else '') ~ " from " ~ tmp ~ "text as t where p.url = t.url") -%}
    {%- if f['type'] == 'csv' and f['skip'] -%}
      {%- do run_query("update " ~ tmp ~ "plan as p set parser = null, reject = t.bad_top from " ~ tmp ~ "text as t where t.url = p.url and t.bad_top is not null; delete from " ~ tmp ~ "text where bad_top is not null") -%}
    {%- endif -%}
  {%- endif -%}
  {%- if n_large -%}
    {%- do run_query("update " ~ tmp ~ "plan set parser = " ~ ("'json_stream'" if f['type'] == 'json' else "'large'") ~ " where batch = " ~ batch ~ " and parser is null and reject is null and not (" ~ small ~ ")") -%}
  {%- endif -%}
  {#- read_blob says nothing about a name it doesn't find. A file nobody read must not count as loaded. -#}
  {%- do run_query("update " ~ tmp ~ "plan set reject = 'the file was listed, but the server did not find it when it was read' where batch = " ~ batch ~ " and parser is null and reject is null") -%}
  {%- if n_large and f['type'] == 'csv' -%}
    {%- set any = _fi_read_lines(tmp, batch, f, skip_errors) -%}
    {%- if any -%}
      {#- The first two lines, or if one isn't UTF-8 (the mark at the start) the two after it. -#}
      {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = " ~ _fi_utf16() ~ " where batch = " ~ batch ~ " and parser = 'large' and url in (select l.url from " ~ tmp ~ "lines as l join (select url, min(rowid) as first_rid from " ~ tmp ~ "lines group by url) as b using (url) where l.rowid = b.first_rid and (l.nul or l.nul2) or l.rowid = b.first_rid + 1 and l.nul)") -%}
      {%- if packed -%}{%- do _fi_check_length(tmp, batch, f) -%}{%- endif -%}
    {%- endif -%}
    {%- if any and (f['skip'] or f['escape']) -%}{%- do _fi_retext_large(tmp, batch, f, grammar, h is not none, max_exact_bytes, skip_errors) -%}{%- endif -%}
  {%- endif -%}
  {%- set found = _fi_read_headers(tmp, batch, f, h, grammar, width, told, slices) if h else {'maps': {0: range(1, width + 1) | list}, 'copies': {}} -%}
  {%- set maps = found['maps'] -%}
  {%- set parsers = {} -%}
  {%- for r in run_query("select parser, count(*) from " ~ tmp ~ "plan where batch = " ~ batch ~ " group by parser").rows -%}{%- do parsers.update({r[0]: r[1] | int}) -%}{%- endfor -%}

  {#- With header_columns, files that need another mapping of fields to columns are read in a group of their own. -#}
  {%- set numbered = " from (select *, rowid as rid from " ~ tmp ~ "%s) as r join (select url, min(rowid) as first_rid from " ~ tmp ~ "%s group by url) as b using (url) join " ~ tmp ~ "plan as p using (url) where p.reject is null" -%}

  {%- if f['type'] == 'json' -%}
    {%- set paths = [] -%}{%- for p in json_paths -%}{%- do paths.append(_fi_str(p)) -%}{%- endfor -%}
    {%- set fields = " ->> [" ~ paths | join(', ') ~ "]" if paths else " ->> ['$']" -%}
    {%- if parsers.get('json_lines') or parsers.get('json_document') -%}
      {%- do run_query("create temp table " ~ tmp ~ "rec as select url, unnest(l) as r, generate_subscripts(l, 1) as line from (select url, case parser when 'json_document' then [body] else string_split(body, chr(10)) end as l from "
            ~ tmp ~ "text where body is not null)") -%}
      {%- set whole = "select t.url from (select url, length(any_value(body)) as size from " ~ tmp ~ "text group by url) as t join (select url, sum(length(r)) + count(*) - 1 as size from " ~ tmp ~ "rec group by url) as c using (url) where t.size = c.size" -%}
      {%- do run_query("update " ~ tmp ~ "plan as p set records = coalesce(c.n, 0) from (" ~ whole ~ ") as w left join (select url, count(*) as n from " ~ tmp ~ "rec where trim(r, chr(9) || chr(13) || ' ') <> '' group by url) as c using (url) where w.url = p.url") -%}
      {%- do run_query(_fi_drop_sql(tmp, ['text'])) -%}
      {#- Unnesting runs on one thread, so everything else happens here. -#}
      {%- set not_blank = " where trim(r, chr(9) || chr(13) || ' ') <> ''" -%}
      {#- A mark (see _fi_convert_text): the row had bytes that are not UTF-8. The JSON around it can be valid. -#}
      {%- set parsed_rec = "select *, c1" ~ fields ~ " as __fi_j from (select url, ok, marked, case when ok then r end::json as c1, row_number() over (partition by url order by line) as row_no from (select *, json_valid(r) as ok, contains(r, chr(1114111)) as marked from " ~ tmp -%}
      {%- set parsed_end = not_blank ~ "))" -%}
      {%- do run_query("create temp table " ~ tmp ~ "exact as " ~ parsed_rec ~ "rec" ~ parsed_end) -%}
      {%- if run_query("select count(*) from " ~ tmp ~ "exact where not ok").rows[0][0] | int -%}
        {#- Invalid lines: broken, or parts of a document that spans lines. In those files, put lines
            together: a document begins at a line that starts with a brace or bracket, and goes on
            until a line that is only the closing one. Any other line stands alone, so a broken line
            costs only itself. (read_json would stop at the first broken one.) -#}
        {%- do run_query("create temp table " ~ tmp ~ "joined as
              with marked as (
                select *, regexp_matches(r, '^[{\\[]') as opens, regexp_matches(r, '^[}\\]]\\s*$') as closes
                from (select *, json_valid(r) as ok from " ~ tmp ~ "rec" ~ not_blank ~ " and url in (select url from " ~ tmp ~ "exact where not ok))
              ), placed as (
                select *, max(line) filter (opens and not ok) over before as last_open, max(line) filter (closes or (opens and ok)) over before as last_close
                from marked window before as (partition by url order by line rows between unbounded preceding and 1 preceding)
              ), numbered as (
                select *, count(*) filter (opens or last_open is null or last_close > last_open) over (partition by url order by line) as doc from placed
              )
              select url, string_agg(r, chr(10) order by line) as r, min(line) as line from numbered group by url, doc") -%}
        {%- do run_query("update " ~ tmp ~ "plan as p set records = c.docs from (select url, count(*) as docs, sum(length(r)) as size from " ~ tmp ~ "joined group by url) as c join (select url, sum(length(r)) + count(*) as size from " ~ tmp ~ "rec" ~ not_blank ~ " group by url) as t using (url)
              where c.url = p.url and p.records is not null and c.size + c.docs = t.size") -%}
        {%- do run_query("delete from " ~ tmp ~ "exact where url in (select url from " ~ tmp ~ "joined); insert into " ~ tmp ~ "exact by name " ~ parsed_rec ~ "joined" ~ parsed_end ~ "; drop table " ~ tmp ~ "joined") -%}
      {%- endif -%}
      {%- do sources.append("select " ~ meta | replace('%s', 'r.row_no') ~ ", r.c1, r.__fi_j, case when r.marked then 'invalid UTF-8' when not r.ok then 'invalid JSON' end as __fi_error from " ~ tmp ~ "exact as r join " ~ tmp ~ "plan as p using (url)") -%}
    {%- endif -%}
    {%- if parsers.get('json_stream') -%}
      {%- set sql = "create or replace temp table " ~ tmp ~ "large as select filename as url, json as c1, json" ~ fields ~ " as __fi_j from read_json_objects(getvariable('fi_files'), format = 'unstructured', filename = true, hive_partitioning = false, maximum_object_size = " ~ _fi_max_line(f) ~ ")" -%}
      {%- set any = _fi_read_lines(tmp, batch, f, skip_errors) -%}
      {%- if any and packed -%}{%- do _fi_check_length(tmp, batch, f) -%}{%- endif -%}
      {%- if any and _fi_read_files(tmp, "batch = " ~ batch ~ " and parser = 'json_stream'", sql, skip_errors) -%}
        {%- do run_query("update " ~ tmp ~ "plan as p set records = coalesce(c.n, 0) from " ~ tmp ~ "lines as l left join (select url, count(*) as n, " ~ _fi_ink('c1::varchar') ~ " as size from " ~ tmp ~ "large group by url) as c using (url)
              where l.url = p.url and p.batch = " ~ batch ~ " and p.parser = 'json_stream' and coalesce(c.size, 0) = l.size") -%}
        {%- do sources.append("select " ~ meta | replace('%s', 'r.rid - b.first_rid + 1') ~ ", r.c1, r.__fi_j, null::varchar as __fi_error" ~ numbered | replace('%s', 'large')) -%}
      {%- endif -%}
    {%- endif -%}
    {%- do _fi_skip_changed(tmp, batch, slices) -%}
    {{ return({'sources': sources or [no_files ~ ", null::json as c1, null::varchar[] as __fi_j, null::varchar as __fi_error where false"], 'rejects': none, 'used': []}) }}
  {%- endif -%}

  {%- set quoted_nulls = f['null_if'] == [''] -%}
  {%- set opts = "getvariable('fi_files'), auto_detect = false, header = false, delim = " ~ _fi_str(f['delimiter'])
        ~ ", quote = " ~ _fi_str(f['quote']) ~ ", escape = " ~ _fi_str(f['quote']) ~ ", nullstr = '', allow_quoted_nulls = " ~ quoted_nulls | lower
        ~ ", null_padding = true, parallel = false, filename = true, hive_partitioning = false, " ~ _fi_line_size(f) -%}
  {%- set values = [] -%}
  {%- set rejects = [] -%}
  {%- set used = [] -%}
  {%- for map_id, fields in maps.items() -%}
    {%- set group = {} -%}
    {%- for r in run_query("select parser, count(*) from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser is not null and map_id = " ~ map_id ~ " group by parser").rows -%}{%- do group.update({r[0]: r[1] | int}) -%}{%- endfor -%}
    {%- set suffix = '' if map_id == 0 else '_' ~ map_id -%}
    {%- set group_files = "batch = " ~ batch ~ " and parser in (%s) and map_id = " ~ map_id -%}
    {%- set copies = found['copies'].get(map_id, []) -%}
    {%- set all_fields = fields + copies | sum(attribute='at', start=[]) -%}
    {%- set columns = [] -%}{%- for i in range(1, all_fields | max + 1) -%}{%- do columns.append('c' ~ i) -%}{%- endfor -%}
    {%- set columns = columns or ['c1'] -%}
    {%- set field = {0: 'null::varchar'} -%}
    {%- for i in all_fields if i -%}
      {%- set v = 'r.c' ~ i -%}
      {%- if f['trim'] -%}{%- set v = "case when p.parser <> 'fast' then trim(" ~ v ~ ", ' ') else " ~ v ~ " end" -%}{%- endif -%}
      {%- do field.update({i: _fi_null_if(v, f) if f['trim'] or not quoted_nulls else v}) -%}
    {%- endfor -%}
    {%- set values = [] -%}{%- for i in fields -%}{%- do values.append(field[i] ~ ' as c' ~ loop.index) -%}{%- endfor -%}
    {%- set error = _fi_copies_differ(copies, field) -%}

    {%- if group.get('fast') or group.get('fast_trim') -%}
      {#- strict_mode = false so that extra columns are dropped; the files are known to be regular. At least two
          columns: with one, the reader makes a row of a blank line. -#}
      {%- set cols = [] -%}{%- for c in (columns if columns | length > 1 else ['c1', 'c2']) -%}{%- do cols.append("'" ~ c ~ "': 'VARCHAR'") -%}{%- endfor -%}
      {%- set table = 'fast' ~ suffix -%}{%- do used.append(table) -%}
      {%- set sql = "create or replace temp table " ~ tmp ~ table ~ " as select filename as url, " ~ columns | join(', ') ~ " from read_csv(" ~ opts ~ ", strict_mode = false, columns = {" ~ cols | join(', ') ~ "})" -%}
      {%- if _fi_read_files(tmp, group_files | replace('%s', "'fast', 'fast_trim'"), sql, skip_errors) -%}
        {%- do _fi_drop_top(tmp, table, f) -%}
        {%- do sources.append("select " ~ meta | replace('%s', 'r.rid - b.first_rid + 1') ~ ", " ~ values | join(', ') ~ ", " ~ error ~ " as __fi_error" ~ numbered | replace('%s', table)) -%}
      {%- endif -%}
    {%- endif -%}

    {%- if group.get('large') -%}
      {#- Not checked: DuckDB's strict reader, which rejects malformed rows instead of
          guessing. Strict also means a row wider than the declared columns fails, so declare spares. -#}
      {%- set cols = [] -%}{%- for i in range(1, [columns | length, width] | max + 201) -%}{%- do cols.append("'c" ~ i ~ "': 'VARCHAR'") -%}{%- endfor -%}
      {%- set table = 'large' ~ suffix -%}{%- do used.append(table) -%}
      {%- set strict = opts ~ ", strict_mode = true, columns = {" ~ cols | join(', ') ~ "}" ~ (", encoding = 'latin-1'" if f['latin1'] else '') -%}
      {%- set sql = _fi_drop_sql(tmp, ['rejects' ~ suffix, 'scans' ~ suffix]) ~ "; create or replace temp table " ~ tmp ~ table ~ " as select filename as url, " ~ columns | join(', ') ~ " from read_csv(" ~ strict
            ~ (", ignore_errors = true, store_rejects = true, rejects_table = '" ~ tmp ~ "rejects" ~ suffix ~ "', rejects_scan = '" ~ tmp ~ "scans" ~ suffix ~ "'" if skip_errors else '') ~ ")" -%}
      {%- if _fi_read_files(tmp, group_files | replace('%s', "'large'"), sql, skip_errors) -%}
        {%- do _fi_drop_top(tmp, table, f) -%}
        {%- set all = [] -%}{%- for i in range(1, cols | length + 1) -%}{%- do all.append('c' ~ i) -%}{%- endfor -%}
        {%- do _fi_count_records(tmp, batch, map_id, table, f, strict, all, suffix, skip_errors) -%}
        {#- The two things this parser can't do like the others must not go unnoticed. -#}
        {%- set note = '' -%}
        {%- if f['trim'] -%}
          {%- set blanks = [] -%}{%- for i in fields if i -%}{%- do blanks.append("c" ~ i ~ " <> trim(c" ~ i ~ ", ' ')") -%}{%- endfor -%}
          {%- set n_blanks = run_query("select count(*) from " ~ tmp ~ table ~ " where " ~ (blanks | join(' or ') or 'false')).rows[0][0] | int -%}
          {%- if n_blanks -%}{%- set note = "; trim_space trimmed " ~ n_blanks ~ " row(s) in them, also where the blanks were inside quotes and should have stayed" -%}{%- endif -%}
        {%- endif -%}
        {{ log(model.name ~ ": WARNING: " ~ group['large'] ~ " file(s), compressed or over " ~ max_exact_bytes // 1000000 ~ " MB (exact_parser_max_mb), were read without checking the width of their rows (parser = 'large' in the ledger)" ~ note, info=True) }}
        {%- do sources.append("select " ~ meta | replace('%s', 'r.rid - b.first_rid + 1') ~ ", " ~ values | join(', ') ~ ", " ~ error ~ " as __fi_error" ~ numbered | replace('%s', table)) -%}
        {%- if skip_errors -%}
          {%- do run_query(("insert into " ~ tmp ~ "bad" if rejects else "create or replace temp table " ~ tmp ~ "bad as") ~ " select s.file_path as url, r.line, r.error_type::varchar as error_type from " ~ tmp ~ "rejects" ~ suffix ~ " as r join " ~ tmp ~ "scans" ~ suffix ~ " as s using (scan_id, file_id)") -%}
          {%- do rejects.append(suffix) -%}
        {%- endif -%}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}

  {%- if parsers.get('exact') -%}
    {#- A record is the longest well-formed one, else the rest of the line, which is rejected. -#}
    {%- set body = "ltrim(body, chr(65279))" -%}
    {%- if f['skip'] -%}{%- set body = "regexp_replace(body, '^(?:[^\\n]*(?:\\n|$)){" ~ f['skip'] ~ "}', '')" -%}{%- endif -%}
    {%- do run_query("create temp table " ~ tmp ~ "rec as select url, unnest(l) as r, generate_subscripts(l, 1) as row_no, len(l) as pieces, size, false as stray from (select url, length(body) as size, case when body = '' then [''] else regexp_extract_all(body, "
          ~ _fi_str(grammar['record'] ~ '|[^\\r\\n]*(?:\\r?\\n|\\r)?') ~ ") end as l from (select url, " ~ body ~ " as body from " ~ tmp ~ "text where body is not null" ~ (" and url in (select url from " ~ tmp ~ "plan where parser = 'exact')" if h else '') ~ "))") -%}
    {%- do run_query(_fi_drop_sql(tmp, ['text'])) -%}
    {#- The records together must be the whole text. -#}
    {%- do run_query("update " ~ tmp ~ "plan as p set records = c.n from (select url, count(*) filter (r not in ('', chr(10), chr(13), chr(13) || chr(10))) as n from " ~ tmp ~ "rec group by url having sum(length(r)) = any_value(size)) as c where c.url = p.url") -%}
    {#- A line that ends in CR alone, in a file with other line ends: is the CR a line end or a part of a value? -#}
    {%- set bare = "select url, row_no from " ~ tmp ~ "rec where ends_with(r, chr(13)) and row_no < pieces and url in (select url from " ~ tmp ~ "plan where batch = " ~ batch ~ ")" -%}
    {%- if run_query(bare ~ " limit 1").rows | length -%}
      {%- do run_query("update " ~ tmp ~ "rec as r set stray = true from (select url, row_no from (" ~ bare ~ ") union select url, row_no + 1 from (" ~ bare ~ ")) as b where b.url = r.url and b.row_no = r.row_no") -%}
    {%- endif -%}
    {#- Row numbers count records, not the blank lines between them. -#}
    {%- set blank = "r in ('', chr(10), chr(13), chr(13) || chr(10))" -%}
    {%- if run_query("select 1 from " ~ tmp ~ "rec where " ~ blank ~ " and row_no < pieces limit 1").rows | length -%}
      {%- do run_query("create or replace temp table " ~ tmp ~ "rec as select * replace (row_number() over (partition by url order by row_no) as row_no) from " ~ tmp ~ "rec where not " ~ blank) -%}
    {%- endif -%}
    {%- set uneven = namespace(rows=0, files=0) -%}
    {%- for map_id, fields in maps.items() -%}
      {%- set mine = "select url from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser = 'exact' and map_id = " ~ map_id -%}
      {%- if maps | length == 1 or run_query(mine ~ " limit 1").rows | length -%}
        {%- set table = 'exact' if map_id == 0 else 'exact_' ~ map_id -%}{%- do used.append(table) -%}
        {#- open_end: blanks between an unquoted last field and a CRLF. With trim_space Snowflake keeps them, as
            if it trimmed before it dropped the CR. A blank after a closing quote is not part of the field. -#}
        {#- With row_layouts, g is the row with its fields in the order of c1, c2, ...: a row as wide as the
            header by the header, another by the layout of its width. The header wins if both have that
            width, because it comes from the file itself. -#}
        {%- set rows = h['rows'] if h else [] -%}
        {%- set exact_values = [] -%}
        {%- for i in fields -%}
          {%- set number = loop.index -%}
          {%- set last = ["len(f) = " ~ i ~ (" and (width is null or len(f) = width)" if rows else '')] if i else [] -%}
          {%- for row in rows if row['map'][number - 1] == row['width'] -%}{%- do last.append("len(f) = " ~ row['width'] ~ " and len(f) <> width") -%}{%- endfor -%}
          {%- set raw = 'g[' ~ number ~ ']' if rows else 'f[' ~ i ~ ']' if i else none -%}
          {%- do exact_values.append((_fi_field_value(raw, f, keep_end="(open_end and (" ~ last | join(' or ') ~ "))" if last else none) if raw else 'null::varchar') ~ ' as c' ~ number) -%}
        {%- endfor -%}
        {%- set differ = [] -%}
        {%- set by_header = {'copies': found['copies'].get(map_id, []), 'where': "(width is null or len(f) = width)"} -%}
        {%- for layout in [by_header] + rows if layout['copies'] -%}
          {%- set field = {} -%}
          {%- for i in layout['copies'] | sum(attribute='at', start=[]) -%}{%- do field.update({i: _fi_field_value('f[' ~ i ~ ']', f)}) -%}{%- endfor -%}
          {%- set error = _fi_copies_differ(layout['copies'], field) -%}
          {%- set where = layout.get('where') or "len(f) = " ~ layout['width'] ~ " and len(f) <> width" -%}
          {%- do differ.append(", case when " ~ where ~ " then " ~ error ~ " end" if rows else ", " ~ error) -%}
        {%- endfor -%}
        {%- set by_width = [] -%}{%- set widths = [] -%}
        {%- for row in rows -%}{%- do widths.append(row['width']) -%}{%- do by_width.append(" when len(f) = " ~ row['width'] ~ " then list_select(f, " ~ row['map'] ~ ")") -%}{%- endfor -%}
        {%- do run_query("create temp table " ~ tmp ~ table ~ " as select url, row_no, "
              ~ ("coalesce(error, case when len(f) not in (width, " ~ widths | join(', ') ~ ") then 'the row has ' || len(f) || ' fields, the header ' || width end" ~ differ | join('') ~ ") as error" if rows else "coalesce(error" ~ differ | join('') ~ ") as error" if differ else "error") ~ ", "
              ~ ("case when error is null and len(f) <> width then len(f) end as other_width, " if h else '') ~ exact_values | join(', ') ~ " from (select *"
              ~ (", case when width is null or len(f) = width then " ~ ("f" if map_id == 0 else "list_select(f, " ~ fields ~ ")") ~ by_width | join('') ~ " end as g" if rows else '') ~ " from (select url, row_no, " ~ ("width, " if h else '')
              ~ "case when contains(r, chr(1114111)) then 'invalid UTF-8' when stray then 'a carriage return outside quotes, not followed by a line feed' when not regexp_full_match(r, " ~ _fi_str(grammar['record']) ~ ") then 'malformed quoted field' end as error, "
              ~ "regexp_matches(r, " ~ _fi_str((' ' if not f['quote'] else '[^' ~ _fi_rx(f['quote']) ~ ' ] +') ~ '\\r\\n?$') ~ ") as open_end, "
              ~ "regexp_extract_all(" ~ _fi_str(f['delimiter']) ~ " || regexp_replace(r, '\\r?\\n?$', ''), " ~ _fi_str(_fi_rx(f['delimiter']) ~ '(' ~ grammar['field'] ~ ')') ~ ", 1) as f from "
              ~ tmp ~ "rec" ~ (" join (" ~ mine | replace('select url', 'select url, width') ~ ") using (url)" if h else '') ~ " where r not in ('', chr(10), chr(13), chr(13) || chr(10))))") -%}
        {%- if h -%}
          {%- set odd = "select url, count(*) as n, string_agg(distinct other_width, ', ' order by other_width) as widths from " ~ tmp ~ table ~ " where other_width is not null group by url" -%}
          {%- set n_odd = run_query("select coalesce(sum(n), 0), count(*) from (" ~ odd ~ ")").rows[0] -%}
          {%- if n_odd[1] | int -%}
            {%- do run_query("update " ~ tmp ~ "plan as p set layout = p.layout || '; also rows of ' || case when length(o.widths) > 40 then 'many widths' else o.widths || ' fields' end from (" ~ odd ~ ") as o where o.url = p.url") -%}
            {%- set uneven.rows = uneven.rows + n_odd[0] | int -%}{%- set uneven.files = uneven.files + n_odd[1] | int -%}
          {%- endif -%}
        {%- endif -%}
        {%- do sources.append("select " ~ meta | replace('%s', 'r.row_no') ~ ", " ~ names | join(', ') ~ ", r.error as __fi_error from " ~ tmp ~ table ~ " as r join " ~ tmp ~ "plan as p using (url)") -%}
      {%- endif -%}
    {%- endfor -%}
    {%- if uneven.rows -%}
      {{ log(model.name ~ ": " ~ ("" if h['rows'] else "WARNING: ") ~ uneven.rows ~ " row(s) in " ~ uneven.files ~ " file(s) are not as wide as their header; " ~ ("read by row_layouts, or rejected if their width is not in it"
           if h['rows'] else "their fields were counted from the left as if they were. If such rows have a layout of their own, set row_layouts"), info=True) }}
    {%- endif -%}
  {%- endif -%}
  {%- do _fi_skip_changed(tmp, batch, slices) -%}
  {%- set none_left = [] -%}{%- for c in names -%}{%- do none_left.append("null::varchar as " ~ c) -%}{%- endfor -%}
  {{ return({'sources': sources or [no_files ~ ", " ~ none_left | join(', ') ~ ", null::varchar as __fi_error where false"], 'used': used,
             'rejects': "select url, count(distinct line) as n, 'line ' || min(line) || ': ' || arg_min(error_type, line) as first_error from " ~ tmp ~ "bad where url in (select url from " ~ tmp ~ "plan where reject is null) group by 1" if rejects else none}) }}
{%- endmacro %}

{# ---------------------------------------------------------------- schema changes -------- #}

{# Bring an existing table to the model's columns without losing data. The files already in the
   ledger are not read again, so emptying the table (as rebuilding it would) loses their rows. #}
{% macro _fi_sync_schema(relation, src, mode, drop_removed) -%}
  {%- set tgt = {} -%}
  {%- for r in run_query("describe " ~ relation).rows -%}{%- do tgt.update({r[0] | lower: {'name': r[0], 'type': r[1]}}) -%}{%- endfor -%}
  {%- set src_names = src | map(attribute='name') | map('lower') | list -%}
  {%- set ddl = [] -%}
  {%- for c in src -%}
    {%- set have = tgt.get(c['name'] | lower) -%}
    {%- set col = adapter.quote(c['name']) -%}
    {%- if have is none -%}
      {%- do ddl.append("alter table " ~ relation ~ " add column " ~ col ~ " " ~ c['type']) -%}
      {{ log(model.name ~ ": WARNING: new column " ~ col ~ " is NULL in rows loaded before now; run with --full-refresh to read the files again", info=True) }}
    {%- elif have['type'] != c['type'] -%}
      {#- Convert only if every stored value survives the round trip. -#}
      {%- set lost = run_query("select count(*) from " ~ relation ~ " where " ~ col ~ " is not null and try_cast(try_cast(" ~ col ~ " as " ~ c['type'] ~ ") as " ~ have['type'] ~ ") is distinct from " ~ col).rows[0][0] | int -%}
      {%- if lost -%}
        {{ exceptions.raise_compiler_error("file_ingest: column " ~ col ~ " of " ~ relation ~ " changes from " ~ have['type'] ~ " to " ~ c['type'] ~ ", which would alter " ~ lost
             ~ " stored values. Nothing was changed. Run with --full-refresh to load all files again, or convert the column yourself.") }}
      {%- endif -%}
      {%- do ddl.append("alter table " ~ relation ~ " alter column " ~ col ~ " set data type " ~ c['type']) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- for key, c in tgt.items() if key not in src_names -%}
    {%- if mode == 'sync_all_columns' -%}
      {%- set col = adapter.quote(c['name']) -%}
      {%- set kept = 0 if drop_removed else run_query("select count(" ~ col ~ ") from " ~ relation).rows[0][0] | int -%}
      {%- if kept -%}
        {{ log(model.name ~ ": WARNING: column " ~ col ~ " is no longer in the model but holds " ~ kept ~ " values, so it is kept; set drop_removed_columns=true to drop it", info=True) }}
      {%- else -%}
        {%- do ddl.append("alter table " ~ relation ~ " drop column " ~ col) -%}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if ddl -%}
    {{ log(model.name ~ ": schema change (" ~ mode ~ "): " ~ ddl | length ~ " column(s)", info=True) }}
    {%- do run_query("begin; " ~ ddl | join('; ') ~ "; commit") -%}
  {%- endif -%}
{%- endmacro %}

{# ---------------------------------------------------------------- listing --------------- #}

{# The globs that list a location. The location itself is a name: its [ * and ? are only characters.
   Without list_glob, the literal start of file_pattern narrows the listing, if every match has it: not with
   an alternative at the top level ('a.*|b.*'). To find those, leave out escaped characters, then
   character classes, then groups from the inside out. #}
{% macro _fi_globs(location, list_glob, file_pattern) -%}
  {%- if '://' in location and '\\' in location -%}{{ exceptions.raise_compiler_error("file_ingest: the location has a backslash, and the server can't open such a name: " ~ location) }}{%- endif -%}
  {%- set folder = modules.re.sub('([\\[*?])', '[\\1]', location) -%}
  {%- if list_glob -%}{{ return([folder ~ list_glob]) }}{%- endif -%}
  {%- set pattern = file_pattern or '' -%}
  {%- set lit = modules.re.match('^\\^?([A-Za-z0-9_/=-]*)(.?)', pattern) -%}
  {%- set prefix = lit.group(1)[:-1] if lit.group(2) in ('*', '?', '{', '+') else lit.group(1) -%}
  {%- set rest = namespace(text=modules.re.sub('\\[\\^?\\]?[^\\]]*\\]', '', modules.re.sub('\\\\.', '', pattern))) -%}
  {%- for _ in range(rest.text.count('(')) -%}{%- set rest.text = modules.re.sub('\\([^()]*\\)', '', rest.text) -%}{%- endfor -%}
  {%- if not prefix or '|' in rest.text or '\\Q' in pattern -%}{{ return([folder ~ '**']) }}{%- endif -%}
  {{ return([folder ~ prefix ~ '*', folder ~ prefix ~ '*/**']) }}
{%- endmacro %}

{# The files of a location: url, file_name, size, last_modified. read_blob takes size and last_modified from the
   listing: no request per file unless content is selected. PATTERN semantics: the whole path below location
   has to match. The typed empty branch: with no files at all, read_blob has no size or last_modified. #}
{% macro _fi_listing(globs, location, file_pattern) -%}
  {%- set list = [] -%}{%- for g in globs -%}{%- do list.append(_fi_str(g)) -%}{%- endfor -%}
  {{ return("select distinct filename as url, regexp_replace(filename, '^[a-z0-9]+://[^/]+/', '') as file_name, size, last_modified at time zone 'UTC' as last_modified
        from (select null::varchar as filename, null::bigint as size, null::timestamptz as last_modified where false" ~ (" union all by name select * from read_blob([" ~ list | join(', ') ~ "], allow_empty = true)" if list else '') ~ ")
        where size > 0 and not ends_with(filename, '/')" ~ (" and regexp_full_match(substr(filename, " ~ (location | length + 1) ~ "), " ~ _fi_str(file_pattern) ~ ", 's')" if file_pattern else '')) }}
{%- endmacro %}

{# ---------------------------------------------------------------- materialization ------- #}

{% materialization file_ingest, adapter='hardcharger' -%}
  {%- set location = config.require('location') -%}
  {%- set location = location if location.endswith('/') else location ~ '/' -%}
  {%- set file_pattern = config.get('file_pattern') -%}
  {%- set f = _fi_format(config.get('file_format') or {}) -%}
  {%- set on_load_error = config.get('on_load_error', default='abort') -%}
  {%- set mode = config.get('on_schema_change_mode', default='append_new_columns') -%}
  {%- set settings = _fi_settings() -%}
  {%- if on_load_error not in ('skip_row', 'abort') -%}{{ exceptions.raise_compiler_error("file_ingest: on_load_error must be skip_row or abort, not " ~ on_load_error) }}{%- endif -%}
  {%- if mode not in ('append_new_columns', 'sync_all_columns') -%}{{ exceptions.raise_compiler_error("file_ingest: on_schema_change_mode must be append_new_columns or sync_all_columns, not " ~ mode) }}{%- endif -%}
  {%- set skip_errors = on_load_error == 'skip_row' -%}

  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set existing = load_cached_relation(this) -%}
  {%- set key = _fi_target_key(target_relation) -%}
  {%- set tmp = '__fi_' ~ modules.re.sub('[^a-z0-9_]', '_', this.identifier | lower) ~ '_' -%}
  {%- set stage_columns = ['metadata_filename', 'metadata_file_row_number', 'metadata_file_content_key', 'metadata_file_last_modified', 'metadata_start_scan_time'] -%}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {%- if config.get('contract') and config.get('contract').enforced -%}
    {{ log(model.name ~ ": WARNING: the enforced contract is ignored: file_ingest checks neither its columns and types nor its constraints", info=True) }}
  {%- endif -%}

  {#- What the model produces: names and types, from the SELECT over an empty stage. -#}
  {%- do _fi_create_date_macros() -%}
  {%- set listed = _fi_header_names(config.get('header_columns')) if config.get('header_columns') else none -%}
  {%- set parsed = _fi_parse_model(sql, stage_columns, f['type'] == 'json', listed, any_name=f['type'] == 'csv' and f['skip'] > 0 and not listed and config.get('match_columns') != 'position') -%}
  {%- set header = _fi_header_config(f, parsed, listed) -%}
  {%- set told = {'layouts': [], 'shown': [], 'more': {}, 'extra': [], 'missing': []} -%}  {#- layouts described in the log -#}
  {%- set stub = [] -%}
  {%- for i in range(1, parsed['width'] + 1) -%}{%- do stub.append("null::" ~ ('json' if f['type'] == 'json' else 'varchar') ~ " as c" ~ i) -%}{%- endfor -%}
  {%- for column in parsed['named'].values() -%}{%- for name in column['spelled'] -%}{%- do stub.append("null::varchar as " ~ adapter.quote(name)) -%}{%- endfor -%}{%- endfor -%}
  {%- if f['type'] == 'json' and parsed['width'] > 1 -%}{{ exceptions.raise_compiler_error("file_ingest: a JSON document has one column, c1") }}{%- endif -%}
  {%- set empty_sql = sql | replace('__file_ingest_stage__', "(select null::varchar as metadata_filename, null::bigint as metadata_file_row_number, null::varchar as metadata_file_content_key, null::timestamp as metadata_file_last_modified, null::timestamptz as metadata_start_scan_time, " ~ stub | join(', ') ~ " where false)") -%}
  {%- set src = [] -%}
  {%- for r in run_query("describe " ~ empty_sql).rows -%}{%- do src.append({'name': r[0], 'type': r[1]}) -%}{%- endfor -%}
  {%- if src | length != parsed['items'] | length -%}{{ exceptions.raise_compiler_error("file_ingest: the SELECT has " ~ parsed['items'] | length ~ " items but gives " ~ src | length ~ " columns; each item must be one column") }}{%- endif -%}

  {#- A model that doesn't use the layout column leaves an older ledger alone: many of them may start at once. -#}
  {%- do file_ingest_setup(database=target_relation.database, add_layout=header is not none) -%}
  {%- set ledger = file_ingest_ledger(database=target_relation.database) -%}

  {#- DuckLake retries a commit that met another one 10 times by default. With 8 threads creating
      tables that was once not enough, so retry more often (for up to about 2 minutes) in this session.
      The settings exist only where DuckLake is loaded; a value someone has changed is left alone. -#}
  {%- if run_query("select 1 from duckdb_settings() where name = 'ducklake_max_retry_count' and value = '10'").rows | length -%}
    {%- do run_query("set session ducklake_max_retry_count = 50; set session ducklake_retry_backoff = 1.1") -%}
  {%- endif -%}

  {#- Start over, or continue from the ledger. -#}
  {%- set fresh = should_full_refresh() or existing is none or not existing.is_table -%}
  {%- set current = _fi_generation(ledger, key) -%}
  {%- set generation = none if fresh else current['id'] -%}
  {%- set prelude = [] -%}
  {%- if fresh -%}
    {%- if existing is not none and not existing.is_table -%}{{ drop_relation_if_exists(existing) }}
    {%- elif existing is not none and adapter.get_catalog_type(target_relation.database) == 'ducklake' -%}
      {#- DuckLake replaces a table without noticing that another run loaded into it meanwhile. That run's rows
          would be gone, and its files recorded as loaded. It does notice for a transaction that also deletes
          from the table or, if there is nothing to delete, inserts into it. -#}
      {%- do prelude.append("truncate table " ~ target_relation if run_query("select 1 from " ~ target_relation ~ " limit 1").rows | length else "insert into " ~ target_relation ~ " default values") -%}
    {%- endif -%}
    {%- do prelude.append("create or replace table " ~ target_relation ~ " as select * from (" ~ empty_sql ~ "\n) limit 0") -%}
  {%- else -%}
    {%- if not current['rows'] and run_query("select 1 from " ~ target_relation ~ " limit 1") | length -%}
      {{ exceptions.raise_compiler_error("file_ingest: " ~ target_relation ~ " has rows but no ledger" ~ (" rows that explain them" if current['id'] else "") ~ ", so loading would duplicate them. Run `dbt run-operation file_ingest_seed --args '{models: ["
           ~ model.name ~ "]}'` to mark its files as loaded, or use --full-refresh to load everything again.") }}
    {%- endif -%}
    {%- do _fi_sync_schema(target_relation, src, mode, config.get('drop_removed_columns', default=false)) -%}
  {%- endif -%}
  {%- set generation = generation or invocation_id ~ ':' ~ key -%}

  {%- set globs = _fi_globs(location, config.get('list_glob'), file_pattern) -%}
  {%- set glob_list = [] -%}{%- for g in globs -%}{%- do glob_list.append(_fi_str(g)) -%}{%- endfor -%}
  {%- do run_query("set variable fi_globs = [" ~ glob_list | join(', ') ~ "]") -%}
  {%- set ci = file_ingest_newest_files() if config.get('ci_mode_enabled', default=true) else none -%}
  {%- do run_query("drop table if exists " ~ tmp ~ "plan") -%}
  {#- Files that were rejected before come last, and of those the ones first that were not tried for longest: with
      max_batches they would else fill every run, and the files behind them would never load.
      again: another version of the file is loaded already. -#}
  {%- do run_query("create temp table " ~ tmp ~ "plan as
      with listed as (
        " ~ _fi_listing(globs if not flags.EMPTY else [], location, file_pattern) ~ "
      ), candidates as (
        select * from listed" ~ (" where last_modified >= " ~ _fi_str(ci['since']) ~ "::timestamp order by last_modified desc, url limit " ~ ci['limit'] | int if ci else '') ~ "
      ), pending as (
        select * from candidates as c where not exists (
          select 1 from " ~ ledger ~ " as l where l.target = " ~ _fi_str(key) ~ " and l.generation = " ~ _fi_str(generation) ~ " and l.event in ('load', 'seed') and l.file_name = c.file_name
            and (l.last_modified is null or date_trunc('second', l.last_modified) = date_trunc('second', c.last_modified))
            and (l.file_size is null or l.file_size = c.size))
      ), ordered as (
        select c.*, max(l.loaded_at) filter (l.event = 'reject' and l.last_modified = c.last_modified and l.file_size = c.size) as rejected, coalesce(bool_or(l.event in ('load', 'seed')), false) as again
        from pending as c left join " ~ ledger ~ " as l on l.target = " ~ _fi_str(key) ~ " and l.generation = " ~ _fi_str(generation) ~ " and l.file_name = c.file_name group by all
      ), running as (
        select *, sum(size) over w - size as bytes_before, row_number() over w - 1 as files_before from ordered window w as (order by rejected nulls first, last_modified, url)
      )
      select url, file_name, size, last_modified, md5(file_name || '|' || size || '|' || last_modified) as content_key, now() as scan_time,
             dense_rank() over (order by bytes_before // " ~ settings['batch_max_mb'] * 1000000 ~ ", files_before // " ~ settings['batch_max_files'] ~ ") as batch, null::varchar as parser, null::varchar as layout, 0 as map_id, null::int as width, null::bigint as records, 0 as top, again,
             case when contains(url, '://') and contains(url, '\\') then 'the name of the file has a backslash, and the server can''t open such a name; rename the file'
                  when contains(url, '://') and contains(url, '?') and regexp_matches(url, '" ~ _fi_packed() ~ "') then 'the name of the compressed file has a question mark, and the server then doesn''t see that it is compressed; rename the file' end as reject
      from running") -%}
  {%- set todo = run_query("select count(*), coalesce(max(batch), 0), coalesce(sum(size), 0) // 1000000 from " ~ tmp ~ "plan").rows[0] -%}
  {%- set batches = todo[1] | int -%}
  {%- set batches = [batches, settings['max_batches']] | min if settings['max_batches'] is not none else batches -%}
  {{ log(model.name ~ ": " ~ todo[0] ~ " new file(s), " ~ todo[2] ~ " MB, " ~ batches ~ " batch(es)" ~ (' (newest files only)' if ci else ''), info=True) }}

  {#- The model's SELECT, guarded. __fi_error names the first failing column, never its value. -#}
  {%- set inner = [] -%}{%- set outer = [] -%}{%- set failed = [] -%}{%- set out_cols = [] -%}
  {%- for item in parsed['items'] -%}
    {%- set col = adapter.quote(src[loop.index0]['name']) -%}
    {%- set guard = item['guard'] and skip_errors -%}
    {%- do inner.append(("try([" ~ item['sql'] ~ "])" if guard else item['sql']) ~ " as __fi_v" ~ loop.index) -%}
    {%- set value = "__fi_v" ~ loop.index ~ ("[1]" if guard else "") -%}
    {#- JSON: as in Snowflake, null_if acts on the text columns of the result, not inside the document. -#}
    {%- if f['type'] == 'json' and src[loop.index0]['type'] | string | upper == 'VARCHAR' -%}{%- set value = _fi_null_if(value, f) -%}{%- endif -%}
    {%- do outer.append(value ~ " as " ~ col) -%}
    {%- do out_cols.append(col) -%}
    {%- if guard -%}{%- do failed.append("when __fi_v" ~ loop.index ~ " is null then " ~ _fi_str('column ' ~ src[loop.index0]['name'])) -%}{%- endif -%}
  {%- endfor -%}
  {%- set grammar = _fi_grammar(f) if f['type'] == 'csv' else none -%}

  {#- abort: one transaction for the whole run, so an error in any file leaves nothing behind.
      skip_row: one per batch, so an interrupted backlog continues where it stopped. On an error dbt
      closes the connection, which rolls back. -#}
  {%- if not skip_errors -%}{%- do run_query("begin") -%}{%- endif -%}
  {%- set begin = "begin; " if skip_errors else "" -%}
  {%- set commit = "; commit" if skip_errors else "" -%}
  {%- set totals = namespace(loaded=0, rejected=0, again=0, example=none, recorded=current['id']) -%}  {#- recorded: the generation the ledger is on -#}
  {%- if batches == 0 and prelude -%}
    {%- if current['files'] -%}{%- do prelude.append(_fi_start_row_sql(ledger, key, generation)) -%}{%- endif -%}
    {%- do run_query(begin ~ prelude | join('; ') ~ commit) -%}
  {%- endif -%}
  {%- for batch in range(1, batches + 1) -%}
    {#- Temp tables live in memory, so each goes as soon as it has been used. -#}
    {%- do run_query(_fi_drop_sql(tmp, ['text', 'fast', 'large', 'rec', 'exact', 'out', 'packed', 'lines', 'inside', 'unread', 'unread_in', 'unread_lines', 'unread_lines_in'])) -%}
    {%- set slices = settings['read_slices'] or run_query("select greatest(16, current_setting('threads')::bigint)").rows[0][0] -%}
    {%- set read = _fi_read_batch(tmp, batch, f, grammar, parsed['width'], parsed['paths'], ([settings['exact_parser_max_mb'], 64] | min if f['type'] == 'json' else settings['exact_parser_max_mb']) * 1000000, settings['fast_parser_min_kb'] * 1000, slices | int, skip_errors, header, told) -%}
    {#- Each header layout is a source of its own, and the server limits the tables that one statement joins. -#}
    {%- for some in read['sources'] | batch(50) -%}
    {%- do run_query(("create temp table " ~ tmp ~ "out as" if loop.first else "insert into " ~ tmp ~ "out") ~ " select __fi_file, __fi_row, case when __fi_error is not null then __fi_error " ~ failed | join(' ') ~ " end as __fi_error, " ~ outer | join(', ')
          ~ " from (select metadata_filename as __fi_file, metadata_file_row_number as __fi_row, __fi_error, " ~ inner | join(', ')
          ~ " from (" ~ some | join(' union all ') ~ ") as " ~ adapter.quote(parsed['alias']) ~ ")") -%}
    {%- endfor -%}
    {%- do _fi_check_records(tmp, batch, read['rejects']) -%}
    {%- do _fi_tell_rejects(tmp, batch, ledger) -%}
    {%- do run_query(_fi_drop_sql(tmp, ['text', 'rec', 'packed', 'lines', 'inside', 'unread', 'unread_in', 'unread_lines', 'unread_lines_in'] + read['used'])) -%}
    {%- if not skip_errors -%}
      {%- set bad = run_query("select file_name, reject from " ~ tmp ~ "plan where batch = " ~ batch ~ " and reject is not null order by 1 limit 1").rows -%}
      {%- if bad | length -%}
        {{ exceptions.raise_compiler_error("file_ingest: " ~ bad[0][0] ~ ": " ~ bad[0][1] ~ " (on_load_error = abort: nothing was loaded)") }}
      {%- endif -%}
      {%- set bad = run_query("select __fi_file, __fi_row, __fi_error from " ~ tmp ~ "out where __fi_error is not null order by 1, 2 limit 1").rows -%}
      {%- if bad | length -%}
        {{ exceptions.raise_compiler_error("file_ingest: " ~ bad[0][0] ~ ", row " ~ bad[0][1] ~ ": " ~ bad[0][2] ~ " (on_load_error = abort: nothing was loaded)") }}
      {%- endif -%}
    {%- endif -%}
    {#- A fresh load begins a new generation with its first ledger row. If all files of the batch were
        skipped there is none, so write a 'start' row: the old generation must not count for the new table. -#}
    {%- if loop.first and prelude and current['files'] and not run_query("select count(*) from " ~ tmp ~ "plan where batch = " ~ batch).rows[0][0] | int -%}
      {%- do prelude.append(_fi_start_row_sql(ledger, key, generation)) -%}
      {%- set totals.recorded = generation -%}
    {%- endif -%}
    {#- Files that could not be read with certainty are recorded as 'reject', which does not count as loaded:
        each run tries them again, and records them again only if the reason changed. Or always with
        max_batches, which needs to know when each was tried. -#}
    {%- set new_reject = "p.reject is not null" if settings['max_batches'] is not none else "p.reject is not null and not exists (select 1 from " ~ ledger ~ " as l where l.target = " ~ _fi_str(key) ~ " and l.generation = " ~ _fi_str(generation)
          ~ " and l.event = 'reject' and l.file_name = p.file_name and l.last_modified = p.last_modified and l.file_size = p.size and l.first_error = p.reject)" -%}
    {%- set n = run_query("select count(*) filter (p.reject is null), count(*) filter (" ~ new_reject ~ "), count(*) filter (p.again and p.reject is null), arg_min(p.file_name, p.last_modified) filter (p.again and p.reject is null) from " ~ tmp ~ "plan as p where p.batch = " ~ batch).rows[0] -%}
    {%- set totals.again = totals.again + n[2] | int -%}{%- set totals.example = totals.example or n[3] -%}
    {#- What the ledger must still say when the batch commits. Creating the table conflicts with other
        runs by itself, so the first batch of a fresh load needs no check. -#}
    {%- set load_sql -%}
      {{ begin }}{% if loop.first and prelude %}{{ prelude | join('; ') }}; {% else %}{{ _fi_lock_sql(target_relation) }};
      select case when (select generation from {{ ledger }} where target = {{ _fi_str(key) }} order by loaded_at desc limit 1)
                    is distinct from {{ _fi_str(totals.recorded) if totals.recorded else 'null::varchar' }}
                  then error('file_ingest: another run loaded or refreshed this table meanwhile; run again') end;
      select case when count(*) > 0 then error('file_ingest: another run loaded some of these files meanwhile; run again') end
        from {{ ledger }} as l join {{ tmp }}plan as p on p.file_name = l.file_name and p.last_modified = l.last_modified and p.size = l.file_size
        where p.batch = {{ batch }} and l.target = {{ _fi_str(key) }} and l.generation = {{ _fi_str(generation) }} and l.event = 'load';{% endif %}
      insert into {{ target_relation }} by name select {{ out_cols | join(', ') }} from {{ tmp }}out where __fi_error is null;
      insert into {{ ledger }} by name
        select {{ _fi_str(key) }} as target, {{ _fi_str(generation) }} as generation, case when p.reject is null then 'load' else 'reject' end as event, p.file_name, p.last_modified, p.size as file_size,
          coalesce(o.good, 0) as rows_loaded, coalesce(o.bad, 0){{ ' + coalesce(j.n, 0)' if read['rejects'] }} as rows_rejected,
          coalesce(p.reject, {{ 'coalesce(j.first_error, o.first_error)' if read['rejects'] else 'o.first_error' }}) as first_error, p.parser,{{ ' p.layout,' if header }} {{ _fi_new_stamp(ledger, key) if fresh and loop.first else "now() at time zone 'UTC'" }} as loaded_at, {{ _fi_str(invocation_id) }} as invocation_id
        from {{ tmp }}plan as p
        left join (select __fi_file, count(*) filter (__fi_error is null) as good, count(__fi_error) as bad,
                     'row ' || min(__fi_row) filter (__fi_error is not null) || ': ' || arg_min(__fi_error, __fi_row) filter (__fi_error is not null) as first_error
                   from {{ tmp }}out group by 1) as o on o.__fi_file = p.file_name
        {% if read['rejects'] %}left join ({{ read['rejects'] }}) as j on j.url = p.url{% endif %}
        where p.batch = {{ batch }} and (p.reject is null or {{ new_reject }}){{ commit }}
    {%- endset -%}
    {%- if n[0] | int or n[1] | int or (loop.first and prelude) -%}{%- do run_query(load_sql) -%}{%- endif -%}
    {%- set done = run_query("select coalesce(sum(rows_loaded), 0), coalesce(sum(rows_rejected), 0), count(*) from " ~ ledger ~ " as l where l.target = " ~ _fi_str(key) ~ " and l.generation = " ~ _fi_str(generation)
          ~ " and l.invocation_id = " ~ _fi_str(invocation_id) ~ " and l.event = 'load' and exists (select 1 from " ~ tmp ~ "plan as p where p.batch = " ~ batch ~ " and p.file_name = l.file_name)").rows[0] -%}
    {%- if done[2] | int or n[1] | int -%}{%- set totals.recorded = generation -%}{%- endif -%}
    {%- set totals.loaded = totals.loaded + done[0] | int -%}
    {%- set totals.rejected = totals.rejected + done[1] | int -%}
    {{ log(model.name ~ ": batch " ~ batch ~ "/" ~ batches ~ ": " ~ done[2] ~ " file(s), " ~ done[0] ~ " rows loaded, " ~ done[1] ~ " rejected", info=True) }}
  {%- endfor -%}
  {%- if not skip_errors -%}{%- do run_query("commit") -%}{%- endif -%}
  {%- do _fi_tell_layouts(told, ledger) -%}
  {%- if totals.again -%}
    {{ log(model.name ~ ": " ~ totals.again ~ " file(s) loaded again, for example " ~ totals.example ~ ": they were replaced after an earlier load, whose rows stay in the table", info=True) }}
  {%- endif -%}
  {%- if totals.rejected -%}
    {{ log(model.name ~ ": WARNING: " ~ totals.rejected ~ " row(s) rejected, " ~ totals.loaded ~ " loaded; see rows_rejected and first_error in " ~ ledger, info=True) }}
  {%- endif -%}
  {%- do run_query(_fi_drop_sql(tmp, ['plan', 'text', 'fast', 'large', 'rec', 'exact', 'out', 'bad', 'rejects', 'scans'])) -%}
  {%- call statement('main') -%} select {{ totals.loaded }} as rows_loaded, {{ totals.rejected }} as rows_rejected {%- endcall -%}

  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {%- do apply_grants(target_relation, config.get('grants'), should_revoke=false) -%}
  {%- do persist_docs(target_relation, model) -%}
  {{ adapter.commit() }}
  {{ run_hooks(post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target_relation]}) }}
{%- endmaterialization %}

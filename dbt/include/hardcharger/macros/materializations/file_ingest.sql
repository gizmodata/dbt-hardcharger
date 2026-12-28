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
   files recorded under older generations count as not loaded. Returns {id, files}; id is none when
   the ledger has nothing for this target.

   Every INSERT can become a small data file (DuckLake without inlining), so the ledger is written only
   when there is something to say: one INSERT per batch, holding its file rows. A 'start' row is
   needed only when a target is emptied and no file is loaded into it. #}
{% macro _fi_generation(ledger, target_key) -%}
  {%- set r = run_query("select generation, count(*) filter (event <> 'start') from " ~ ledger ~ " where target = " ~ _fi_str(target_key)
        ~ " group by generation order by max(loaded_at) desc limit 1").rows -%}
  {{ return({'id': r[0][0], 'files': r[0][1] | int} if r | length else {'id': none, 'files': 0}) }}
{%- endmacro %}

{% macro _fi_start_row_sql(ledger, target_key, generation) -%}
  insert into {{ ledger }} by name select {{ _fi_str(target_key) }} as target, {{ _fi_str(generation) }} as generation,
    'start' as event, now() at time zone 'UTC' as loaded_at, {{ _fi_str(invocation_id) }} as invocation_id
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
   A target that already has a ledger is skipped unless force is true. The file name and
   last-modified columns are found in the model's SQL (metadata_filename AS x); pass
   file_name_column / last_modified_column to override. #}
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
      {%- set file_col = (file_name_column or (f.group(1) if f else 'file_name')) | lower -%}
      {%- set mod_col = (last_modified_column or (m.group(1) if m else 'file_last_modified')) | lower -%}
      {%- if types | length == 0 -%}
        {{ log("file_ingest_seed: " ~ relation ~ " does not exist, skipped", info=True) }}
      {%- elif _fi_generation(ledger, key)['id'] is not none and not force -%}
        {{ log("file_ingest_seed: " ~ relation ~ " already has a ledger, skipped", info=True) }}
      {%- elif file_col not in types -%}
        {{ exceptions.raise_compiler_error("file_ingest_seed: " ~ relation ~ " has no column " ~ file_col ~ "; pass file_name_column") }}
      {%- else -%}
        {%- set gen = invocation_id ~ ':' ~ key -%}
        {%- set mod = 'null::timestamp' if mod_col not in types
              else (adapter.quote(mod_col) ~ " at time zone 'UTC'" if 'TIME ZONE' in (types[mod_col] | upper) else adapter.quote(mod_col) ~ '::timestamp') -%}
        {%- do run_query("begin; " ~ _fi_start_row_sql(ledger, key, gen) ~ "; insert into " ~ ledger ~ " by name select "
              ~ _fi_str(key) ~ " as target, " ~ _fi_str(gen) ~ " as generation, 'seed' as event, " ~ adapter.quote(file_col) ~ " as file_name, "
              ~ mod ~ " as last_modified, count(*) as rows_loaded, now() at time zone 'UTC' as loaded_at, " ~ _fi_str(invocation_id)
              ~ " as invocation_id from " ~ relation ~ " where " ~ adapter.quote(file_col) ~ " is not null group by all; commit") -%}
        {%- set n = run_query("select count(*) from " ~ ledger ~ " where event = 'seed' and generation = " ~ _fi_str(gen)).rows[0][0] -%}
        {{ log("file_ingest_seed: " ~ relation ~ ": " ~ n ~ " files marked as loaded", info=True) }}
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

{# The number of a column that the model reads by its header name. With header_columns, that of the entry
   with this name or alias; without, the names are numbered as they come. #}
{% macro _fi_file_column(name, ctx) -%}
  {%- set key = name | trim | lower -%}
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
   volatile, which TRY refuses). #}
{% macro _fi_parse_model(model_sql, stage_columns, is_json, listed=none) -%}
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
        'stage': (src.get('alias') or '__file_ingest_stage__') | lower, 'numbered': [], 'named': {}, 'listed': listed, 'alias_refs': [],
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
    {%- if item['class'] == 'STAR' -%}{{ exceptions.raise_compiler_error("file_ingest: name the columns; SELECT * is not supported") }}{%- endif -%}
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
  {%- for name in ctx['alias_refs'] if ctx['named'] and not listed or name == 'user' and name not in ctx['aliases'] and ctx['named'] -%}
    {%- if name not in ctx['aliases'] -%}
      {{ exceptions.raise_compiler_error('file_ingest: "user" without the stage\'s alias is the name of the database user. Write ' ~ ctx['stage'] ~ '."user" for the column of the file, or current_user for the database user') }}
    {%- elif name not in ctx['named'] or ctx['aliases'][name].get('class') != 'COLUMN_REF' or ctx['aliases'][name]['column_names'][-1] != 'c' ~ ctx['named'][name]['number'] -%}
      {{ exceptions.raise_compiler_error('file_ingest: "' ~ name ~ '" is an alias in the SELECT and could also be a column of the file. Write ' ~ ctx['stage'] ~ '."' ~ name ~ '" for the column of the file, or repeat the expression that the alias stands for. (With header_columns the columns are known, and an alias can be used if none of them has its name)') }}
    {%- endif -%}
  {%- endfor -%}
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

{# One field and one record as RE2 patterns, for the exact parser. #}
{% macro _fi_grammar(f) -%}
  {%- set d = _fi_rx(f['delimiter']) -%}
  {%- set q = _fi_rx(f['quote']) if f['quote'] else '' -%}
  {%- set sp = ' *' if f['trim'] else '' -%}
  {%- set bs = '\\\\' if f['escape'] else '' -%}
  {%- set esc = '\\\\[^\\n]|' if f['escape'] else '' -%}
  {%- set any = '(?:' ~ esc ~ '[^' ~ d ~ '\\n' ~ bs ~ '])' -%}
  {%- if q -%}
    {%- set quoted = q ~ '(?:[^' ~ q ~ ']|' ~ q ~ q ~ ')*' ~ q -%}
    {#- With trimming, blanks before a quote are not data, so an unquoted field can't start with one. -#}
    {%- set plain = sp ~ '(?:(?:' ~ esc ~ '[^' ~ q ~ d ~ '\\n' ~ bs ~ (' ' if f['trim'] else '') ~ '])' ~ any ~ '*)?' -%}
    {%- set field = '(?:' ~ sp ~ quoted ~ sp ~ '|' ~ plain ~ ')' -%}
  {%- else -%}
    {%- set field = any ~ '*' -%}
  {%- endif -%}
  {{ return({'field': field, 'record': field ~ '(?:' ~ d ~ field ~ ')*\\r?(?:\\n|$)'}) }}
{%- endmacro %}

{# ---------------------------------------------------------------- columns by header name - #}

{# header_columns, or a list like it, as {'entries': the names of c1, c2, ... (each a list: name, aliases), 'owner':
   {name: its entry}}. Names are compared without case and surrounding blanks. #}
{% macro _fi_header_names(columns, setting='header_columns') -%}
  {%- if columns is string or columns is mapping -%}{{ exceptions.raise_compiler_error("file_ingest: header_columns is a list with the header name of c1, c2, ...") }}{%- endif -%}
  {%- set entries = [] -%}{%- set owner = {} -%}
  {%- for column in columns -%}
    {%- set names = [] -%}
    {%- for n in ([column] if column is string else column) -%}{%- do names.append(n | string | trim | lower) -%}{%- endfor -%}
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
   'used': the numbers of the columns the model reads, 'ignore': names, 'rows': the layouts that rows may
   have which are not as wide as their file's header ({'width', 'map'} each), 'search': how many lines from
   the top may hold the header, 'headerless': the columns of files without one, 'by_position': what to do
   with a header that can't be matched}. #}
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
    {%- if config.get('header_ignore') or config.get('on_header_mismatch') or aliases or config.get('row_layouts') or config.get('header_search') or config.get('headerless_layout') -%}{{ exceptions.raise_compiler_error("file_ingest: header_aliases, header_ignore, row_layouts, header_search, headerless_layout and on_header_mismatch need the names of the columns: in the SELECT, or in header_columns") }}{%- endif -%}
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
      {%- if name | string | trim | lower not in parsed['named'] -%}{{ exceptions.raise_compiler_error("file_ingest: header_aliases has '" ~ name ~ "', which the model does not read by that name") }}{%- endif -%}
      {%- do given.update({name | string | trim | lower: [others] if others is string else others | list}) -%}
    {%- endfor -%}
    {%- for name in parsed['named'] -%}{%- do columns.append([name] + given.get(name, [])) -%}{%- endfor -%}
    {%- set names = _fi_header_names(columns, setting='header_aliases') -%}
  {%- endif -%}
  {%- set entries = names['entries'] -%}{%- set owner = names['owner'] -%}
  {%- set ignore = [] -%}
  {%- set given = config.get('header_ignore', default=[]) -%}
  {%- for n in ([given] if given is string else given) -%}
    {%- if n | string | trim | lower in owner -%}{{ exceptions.raise_compiler_error("file_ingest: '" ~ n ~ "' is in header_ignore, but " ~ ("header_columns has it" if listed else "the model reads it")) }}{%- endif -%}
    {%- do ignore.append(n | string | trim | lower) -%}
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
      {%- do names.append(n | string | trim | lower) -%}
      {%- if names[-1] not in owner and names[-1] not in ignore -%}{%- do ignore.append(names[-1]) -%}{%- endif -%}
    {%- endfor -%}
    {%- do layouts.append(names) -%}
  {%- endfor -%}
  {%- set h = {'entries': entries, 'listed': listed is not none, 'names': owner.keys() | list, 'used': used, 'wanted': wanted, 'ignore': ignore, 'rows': [], 'search': search, 'headerless': layouts.pop() if headerless else none, 'by_position': on_mismatch == 'position'} -%}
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
    {%- do h['rows'].append({'width': names | length, 'map': m['map'][:width]}) -%}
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
     error    why the header can't be matched with certainty, else none
   Certain means, for the columns the model reads: each name occurs as often as expected or not at all,
   and no missing column has an unknown one in its place, which would look like a rename. If the model
   gives only the names it reads (listed is false), nobody knows what is next to a column. Then any
   other column could be the missing one, and the others say nothing by themselves. #}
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
  {%- set at_all = [] -%}{%- set map = [] -%}{%- set missing = [] -%}{%- set renamed = [] -%}{%- set seen = {} -%}
  {%- for names in entries -%}
    {%- set number = loop.index -%}
    {%- set read = number in h['used'] -%}
    {%- set key = names | join('\n') -%}
    {%- set at = found.get(key, []) -%}
    {%- set nth = seen.get(key, 0) -%}
    {%- do seen.update({key: nth + 1}) -%}
    {%- set expected = entries | select('equalto', names) | list | length -%}
    {%- if read and at and at | length != expected and not ns.error -%}
      {%- set ns.error = "header has '" ~ names | join("' or '") ~ "' " ~ at | length ~ " times instead of " ~ expected -%}
    {%- endif -%}
    {%- set position = at[nth] if nth < at | length else 0 -%}
    {%- do at_all.append(position) -%}
    {%- do map.append(position if read else number) -%}
    {%- if not position -%}{%- if read -%}{%- do missing.append(names[0]) -%}{%- endif -%}
    {%- else -%}
      {%- if read and header[position - 1] != names[0] -%}{%- do renamed.append(names[0] ~ ' as ' ~ _fi_shown(header[position - 1])) -%}{%- endif -%}
      {%- if position < ns.before -%}{%- set ns.reordered = true -%}{%- endif -%}
      {%- set ns.before = position -%}
    {%- endif -%}
  {%- endfor -%}
  {#- Is an unknown column where a missing one should be, between the same neighbours? -#}
  {%- for position in map -%}{%- if not position and not ns.error -%}
    {%- set i = loop.index0 -%}
    {%- set left = at_all[:i] | reject('equalto', 0) | list -%}
    {%- set right = at_all[i:] | reject('equalto', 0) | list -%}
    {%- set lo = left[-1] if left else 0 -%}
    {%- set hi = right[0] if right else header | length + 1 -%}
    {%- for u in unknown -%}
      {%- if not ns.error and not h['listed'] -%}
        {%- set others = [] -%}{%- for x in unknown -%}{%- do others.append("'" ~ _fi_shown(header[x - 1]) ~ "'") -%}{%- endfor -%}
        {%- set ns.error = "header lacks '" ~ entries[i][0] ~ "'. If it was renamed, add the new name to header_aliases; it could be " ~ others[:8] | join(', ') ~ (' or one of ' ~ (others | length - 8) ~ ' more' if others | length > 8 else '')
              ~ ". If these files never had it, list the header in header_columns, and it is read as NULL" -%}
      {%- elif not ns.error and (lo > hi or lo < u < hi) -%}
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
  {%- if ns.reordered -%}{%- do notes.append('reordered') -%}{%- endif -%}
  {%- set changed = notes or not h['listed'] or header | length != entries | length -%}
  {{ return({'map': map, 'extra': extra, 'tell': changed and (notes or h['listed']), 'missing': missing, 'error': ns.error, 'layout': header | length ~ ' columns' ~ ('; ' if notes else '') ~ notes | join('; ') if changed else 'expected'}) }}
{%- endmacro %}

{# The fields of a header line, as raw text. #}
{% macro _fi_header_fields(line, f, grammar) -%}
  {{ return("regexp_extract_all(" ~ _fi_str(f['delimiter']) ~ " || " ~ line ~ ", " ~ _fi_str(_fi_rx(f['delimiter']) ~ '(' ~ grammar['field'] ~ ')') ~ ", 1)") }}
{%- endmacro %}

{% macro _fi_clean_header(x) -%}{{ return("regexp_replace(ltrim(coalesce(" ~ x ~ ", ''), chr(65279)), '\\r$', '')") }}{%- endmacro %}

{# Say in the log which files of a batch are not loaded, or read by position after all, and why. #}
{% macro _fi_tell_rejects(tmp, batch) -%}
  {%- for file in run_query("select coalesce(reject, layout), count(*), arg_min(file_name, last_modified), any_value(reject) is null from " ~ tmp ~ "plan where batch = " ~ batch ~ " and (reject is not null or starts_with(layout, 'by position; ')) group by 1 order by 2 desc, 1").rows -%}
    {{ log(model.name ~ ": WARNING: " ~ file[1] ~ " file(s) " ~ ("read" if file[3] else "not loaded, and tried again by the next run") ~ ", for example " ~ file[2] ~ ": " ~ file[0], info=True) }}
  {%- endfor -%}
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
        ~ ", lambda x: lower(trim(coalesce(" ~ field ~ ", '')))) else [] end as names from (select distinct line from " ~ table ~ ")") }}
{%- endmacro %}

{# header_search and headerless_layout, for the files without a header where skip_header says: there
   are few, so they are read once more, and their text is changed to what skip_header expects. The
   exact parser then reads them like any other file. Returns notes for the ledger, by the
   line of the header (0: none); the table found has the line of each file.
     header_search      the first line, of so many from the top, with at least half of the names the
                        model reads is the header; the lines above it are skipped
     headerless_layout  the file has no header if its first record has exactly this many fields, none
                        of them is a known column name, and one is empty or starts with a digit,
                        which a header's don't. #}
{% macro _fi_find_headers(tmp, f, h, grammar, slices, strange, known) -%}
  {%- set files = "select url, size from " ~ tmp ~ "plan where parser <> 'large' and " ~ strange -%}
  {%- set n = run_query("select count(*) from (" ~ files ~ ")").rows[0][0] | int -%}
  {%- if not n -%}{{ return({}) }}{%- endif -%}
  {%- do _fi_read_text("create or replace temp table " ~ tmp ~ "moved as", files, n, slices, _fi_text(f), "'exact'", "'exact'", f=f) -%}
  {%- do _fi_skip_changed(tmp, "select url, size, last_modified from " ~ tmp ~ "moved") -%}
  {#- Line 0 is the first record, which may be longer than the first line. -#}
  {%- do run_query("create or replace temp table " ~ tmp ~ "top as select url, line_no, " ~ _fi_clean_header('line') ~ " as line from (
        select url, 0 as line_no, regexp_replace(regexp_extract(ltrim(body, chr(65279)), " ~ _fi_str('^(?:' ~ grammar['record'] ~ ')') ~ "), '\r?\n$', '') as line from " ~ tmp ~ "moved
        union all select url, unnest(range(1, " ~ h['search'] + 1 ~ ")) as line_no, unnest(list_resize(string_split(regexp_extract(body, '^(?:[^\n]*(?:\n|$)){0," ~ h['search'] ~ "}'), chr(10)), " ~ h['search'] ~ ")) as line from " ~ tmp ~ "moved)") -%}
  {%- set names = [] -%}{%- for x in (h['names'] + (h['headerless'] or [])) | unique if x -%}{%- do names.append(_fi_str(x)) -%}{%- endfor -%}
  {%- set headerless = "line_no = 0 and len(names) = " ~ h['headerless'] | length ~ " and not list_has_any(names, [" ~ names | join(', ') ~ "]) and len(list_filter(names, lambda x: regexp_matches(x, '^([-+]?[0-9]|$)'))) > 0" if h['headerless'] else 'false' -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "found as
        with parsed as (select url, line_no, names, len(list_intersect(names, [" ~ known | join(', ') ~ "])) as hits from " ~ tmp ~ "top join (" ~ _fi_line_names(tmp ~ 'top', f, grammar) ~ ") using (line))
        select url, coalesce(min(line_no) filter (line_no > 0 and hits * 2 >= " ~ h['wanted'] | length ~ "), min(line_no) filter (" ~ headerless ~ ")) as header_line from parsed group by url having header_line is not null") -%}
  {%- set layout = [] -%}{%- for x in h['headerless'] or [] -%}{%- do layout.append(_fi_str(x)) -%}{%- endfor -%}
  {%- do run_query("update " ~ tmp ~ "headers as h set names = f.names, hits = " ~ h['wanted'] | length ~ " from (select f.url, case when f.header_line = 0 then [" ~ layout | join(', ') ~ "]::varchar[] else l.names end as names from " ~ tmp ~ "found as f
        join " ~ tmp ~ "top as t on t.url = f.url and t.line_no = f.header_line join (" ~ _fi_line_names(tmp ~ 'top', f, grammar) ~ ") as l on l.line = t.line) as f where f.url = h.url") -%}
  {%- set notes = {} -%}
  {%- for at in run_query("select distinct header_line from " ~ tmp ~ "found order by 1").rows -%}
    {%- set at = at[0] | int -%}
    {%- set here = "select url from " ~ tmp ~ "found where header_line = " ~ at -%}
    {%- do run_query("delete from " ~ tmp ~ "text where url in (" ~ here ~ "); insert into " ~ tmp ~ "text by name select url, parser, size, last_modified, repeat(chr(10), " ~ f['skip'] ~ ") || "
          ~ ("regexp_replace(body, '^(?:[^\n]*(?:\n|$)){" ~ at ~ "}', '')" if at else "ltrim(body, chr(65279))") ~ " as body from " ~ tmp ~ "moved where url in (" ~ here ~ "); update " ~ tmp ~ "plan set parser = 'exact' where url in (" ~ here ~ ")") -%}
    {%- do notes.update({at: "header in line " ~ at if at else "no header"}) -%}
  {%- endfor -%}
  {%- do run_query(_fi_drop_sql(tmp, ['moved', 'top'])) -%}
  {{ return(notes) }}
{%- endmacro %}

{# Decide for each file of a batch how its fields map to c1, c2, ...: fills layout, map_id and reject in the
   plan. Returns the maps, {map_id: positions}; 0 is by position, which the expected header also
   gets, so that it is read exactly as without header_columns. A header is described in the log once
   per run (told). Text of a header that is not recognised is never shown: it may be data. #}
{% macro _fi_read_headers(tmp, batch, f, h, grammar, width, told, slices) -%}
  {%- set lines = ["select url, header from " ~ tmp ~ "text"] -%}
  {%- for file in run_query("select url, " ~ _fi_open('url') ~ " from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser = 'large'").rows -%}
    {%- do lines.append("select " ~ _fi_str(file[0]) ~ " as url, (select line from read_csv(" ~ _fi_str(file[1]) ~ ", auto_detect = false, header = false, delim = chr(31), quote = '', escape = '', skip = " ~ (f['skip'] - 1)
          ~ ", columns = {'line': 'VARCHAR'}, strict_mode = false, ignore_errors = true, parallel = false" ~ (", encoding = 'latin-1'" if f['latin1'] else '') ~ ") limit 1) as header") -%}
  {%- endfor -%}
  {%- if not run_query("select 1 from duckdb_tables() where temporary and table_name = '" ~ tmp ~ "text'").rows | length -%}{%- set lines = lines[1:] -%}{%- endif -%}
  {%- set known = [] -%}{%- for names in h['wanted'] -%}{%- for n in names -%}{%- do known.append(_fi_str(n)) -%}{%- endfor -%}{%- endfor -%}
  {%- set line = _fi_clean_header('header') -%}
  {#- Most files share one header line, so parse each different line once. -#}
  {%- do run_query("create or replace temp table " ~ tmp ~ "lines as select url, " ~ line ~ " as line from (" ~ lines | join(' union all ') ~ ")") -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "headers as select url, names, hits from " ~ tmp ~ "lines join (select line, names, len(list_intersect(names, [" ~ known | join(', ') ~ "])) as hits from (" ~ _fi_line_names(tmp ~ 'lines', f, grammar) ~ ")) using (line)") -%}
  {%- set maps = {0: range(1, width + 1) | list} -%}
  {%- set ids = {maps[0] | join(','): 0} -%}
  {#- Fewer than half of the names the model reads: not this feed's header, or no header at all. -#}
  {%- set strange = "url in (select url from " ~ tmp ~ "headers where hits * 2 < " ~ h['wanted'] | length ~ ")" -%}
  {%- set notes = _fi_find_headers(tmp, f, h, grammar, slices, strange, known) if h['search'] or h['headerless'] else {} -%}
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
      {%- set id = ids.get(positions | join(','), ids | length) -%}
      {%- do ids.update({positions | join(','): id}) -%}{%- do maps.update({id: positions}) -%}
      {%- do run_query("update " ~ tmp ~ "plan set map_id = " ~ id ~ ", width = " ~ fromjson(file[0]) | length ~ ", layout = " ~ _fi_str(m['layout']) ~ where) -%}
      {%- if m['tell'] and m['layout'] not in told -%}
        {%- do told.append(m['layout']) -%}
        {{ log(model.name ~ ": " ~ ("WARNING: " if m['extra'] else "") ~ "header of " ~ file[2] ~ " (" ~ file[1] ~ " file(s) in this batch): " ~ m['layout'] ~ (". Extra columns are not loaded; add them to the model or to header_ignore" if m['extra'] else "")
             ~ (". Missing columns are NULL" if m['missing'] else ""), info=True) }}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}
  {%- for at, note in notes.items() -%}
    {%- do run_query("update " ~ tmp ~ "plan as p set layout = p.layout || " ~ _fi_str('; ' ~ note) ~ " from " ~ tmp ~ "found as f where f.url = p.url and f.header_line = " ~ at ~ " and p.reject is null") -%}
    {%- set n = run_query("select count(*), arg_min(file_name, last_modified) from " ~ tmp ~ "plan join " ~ tmp ~ "found using (url) where header_line = " ~ at).rows[0] -%}
    {{ log(model.name ~ ": " ~ n[0] ~ " file(s), for example " ~ n[1] ~ ", have " ~ ("their " if at else "") ~ note ~ ("" if at else "; read as headerless_layout, first line included"), info=True) }}
  {%- endfor -%}
  {%- if h['rows'] -%}
    {#- Only the exact parser knows how many fields a row has. -#}
    {%- do run_query("update " ~ tmp ~ "plan set reject = 'row_layouts needs the text of the file, which is not read for compressed files and files over exact_parser_max_mb' where batch = " ~ batch ~ " and parser = 'large' and reject is null") -%}
  {%- endif -%}
  {%- do run_query("update " ~ tmp ~ "plan set parser = null where batch = " ~ batch ~ " and reject is not null; drop table " ~ tmp ~ "headers; drop table " ~ tmp ~ "lines; drop table if exists " ~ tmp ~ "found") -%}
  {{ return(maps) }}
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
  {%- set head = ('(?:(?:[^' ~ q ~ '\\r\\n]' ~ ('|' ~ q ~ '[^' ~ q ~ '\\r\\n]*' ~ q if q else '') ~ ')*\\r?\\n){' ~ f['skip'] ~ '}') if f['skip'] else '' -%}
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
      {%- set file = _fi_str(head ~ '(?:' ~ record ~ nl ~ ')*(?:' ~ record ~ ')?(?:' ~ nl ~ ')*') -%}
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
   rows, and the next run would load them again. That run finds the new version by itself.
   found: a query for url, size and last_modified as they were when the file was read. #}
{% macro _fi_skip_changed(tmp, found) -%}
  {%- set changed = run_query("select p.url, p.file_name from " ~ tmp ~ "plan as p join (" ~ found ~ ") as f on f.url = p.url
        where f.size <> p.size or date_trunc('second', f.last_modified at time zone 'UTC') <> date_trunc('second', p.last_modified)").rows -%}
  {%- for file in changed -%}
    {{ log(model.name ~ ": " ~ file[1] ~ " changed since it was listed; the next run loads it", info=True) }}
    {%- do run_query("delete from " ~ tmp ~ "plan where url = " ~ _fi_str(file[0])) -%}
  {%- endfor -%}
{%- endmacro %}

{% macro _fi_drop_sql(tmp, tables) -%}
  {%- set drops = [] -%}{%- for t in tables -%}{%- do drops.append("drop table if exists " ~ tmp ~ t) -%}{%- endfor -%}
  {{ return(drops | join('; ')) }}
{%- endmacro %}

{# (url, parser, body, size, last_modified, and header if asked for) of some of a batch's files. files: a query for url and size.
   For CSV (f), also stray: whether a skipped line has a CR that doesn't end it. Then nobody knows which lines to skip.
   - A UNION ALL of slices, because one read_blob call hands all its files to a single thread.
   - GROUP BY, although url is unique: CREATE TABLE AS keeps the order of its input, and for a UNION of
     table functions DuckDB does that by reading one file after another (25 times slower). #}
{% macro _fi_read_text(into, files, count, slices, body, parser, keep_body, header=none, columns=none, f=none) -%}
  {%- set csv = f and f['type'] == 'csv' -%}
  {%- set k = [slices, count] | min -%}
  {%- do run_query("set variable fi_slices = (select list(l order by s) from (select s, list(" ~ _fi_open('url') ~ ") as l from (select url, (row_number() over (order by size desc, url) - 1) % " ~ k ~ " as s from (" ~ files ~ ")) group by s))") -%}
  {#- Line ends that are all CR, as on very old Macs, become LF. DuckDB's reader would see the CRs, so 'exact'. -#}
  {%- set lf = "select * replace (case when cr then replace(body, chr(13), chr(10)) else body end as body) from (select *, case when contains(body, chr(10)) then false else coalesce(contains(body, chr(13)), false) end as cr from (%s))" if csv else "%s" -%}
  {%- set parser = "case when cr then 'exact' else " ~ parser ~ " end" if csv else parser -%}
  {%- set skipped = "regexp_extract(body, " ~ _fi_str('^(?:[^\n]*(?:\n|$)){' ~ f['skip'] ~ '}') ~ ")" if csv and f['skip'] else none -%}
  {%- if skipped and f['quote'] -%}{%- set q = _fi_rx(f['quote']) -%}{%- set skipped = "regexp_replace(" ~ skipped ~ ", " ~ _fi_str(q ~ '[^' ~ q ~ ']*' ~ q) ~ ", '', 'g')" -%}{%- endif -%}
  {%- set stray = "regexp_matches(" ~ skipped ~ ", '\\r[^\\n]')" if skipped else "false" -%}
  {%- set reads = [] -%}
  {%- for i in range(1, k + 1) -%}{%- do reads.append("select filename as url, " ~ body ~ " as body, octet_length(content) as size, last_modified from read_blob(getvariable('fi_slices')[" ~ i ~ "])") -%}{%- endfor -%}
  {%- do run_query(into ~ " select url, any_value(parser) as parser, any_value(case when parser in (" ~ keep_body ~ ") then body end) as body, any_value(size) as size, any_value(last_modified) as last_modified" ~ (", any_value(header) as header" if header else '') ~ (", bool_or(stray) as stray" if csv else '') ~ " from (select *, " ~ (stray ~ " as stray, " if csv else '') ~ (header ~ " as header, " ~ columns ~ " as header_width, " if header else '') ~ parser ~ " as parser from ("
        ~ lf | replace('%s', reads | join(' union all ')) ~ ")) group by url") -%}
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

{# ---------------------------------------------------------------- one batch ------------- #}

{# DuckDB's reader says nothing when a quote is opened and never closed: with parallel = false, which files with
   line ends inside quotes need, it drops the rest of the file. (Without it, it reports the quote but fails on
   those files.) So the files it read unchecked (of one map_id, in the table that has their rows) are read
   once more as plain lines, and every line has to be accounted for:
     lines = rows + rejected records + lines that continue a quoted value of a record.
   Files with only lines that are whole records, nearly all, need nothing more; and without a quote
   character this can't happen. A file that fails is rejected as a whole, because nobody knows which of
   its rows are right. It does the same for files without a single row: they must have no line either. #}
{% macro _fi_check_unchecked(tmp, batch, parser, map_id, table, f, opts, columns, suffix, skip_errors) -%}
  {%- set mine = "batch = " ~ batch ~ " and parser in (" ~ parser ~ ") and map_id = " ~ map_id ~ " and reject is null" -%}
  {%- set quoted = f['quote'] and parser == "'large'" -%}
  {%- set empty = "url not in (select url from " ~ tmp ~ table ~ ")" -%}
  {%- set some = mine if quoted else mine ~ " and " ~ empty -%}
  {%- if not run_query("select 1 from " ~ tmp ~ "plan where " ~ some ~ " limit 1").rows | length -%}{{ return('') }}{%- endif -%}
  {%- set files = "set variable fi_files = (select list(" ~ _fi_open('url') ~ " order by last_modified, url) from " ~ tmp ~ "plan where %s)" -%}
  {%- set lines = "read_csv(%s, auto_detect = false, header = false, delim = chr(31) || chr(30), quote = '', escape = '', columns = {'line': 'VARCHAR'}, strict_mode = false, parallel = false, filename = true, hive_partitioning = false"
        ~ (", encoding = 'latin-1'" if f['latin1'] else '') ~ "%r)" -%}
  {%- set record = _fi_str(_fi_grammar({'delimiter': f['delimiter'], 'quote': f['quote'], 'trim': false, 'escape': ''})['record']) -%}
  {%- do run_query(files | replace('%s', some)) -%}
  {%- set reported = ", ignore_errors = true, store_rejects = true, rejects_table = '" ~ tmp ~ "unread', rejects_scan = '" ~ tmp ~ "unread_in'" -%}
  {%- do run_query(_fi_drop_sql(tmp, ['unread', 'unread_in'])) -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "lines as select filename as url, " ~ ("coalesce(trim(line, chr(9) || ' '), '') <> ''" if f['type'] == 'json' else "line is not null") ~ " as ink, " ~ ("line is not null and not regexp_full_match(line, " ~ record ~ ")" if quoted else "false") ~ " as odd, " ~ ("case when contains(line, " ~ _fi_str(f['quote']) ~ ") then line end" if quoted else "null::varchar") ~ " as line from " ~ lines | replace('%s', "getvariable('fi_files')") | replace('%r', reported)) -%}
  {#- n: the number of a line in its file. -#}
  {%- set lined = "(select l.url, l.ink, l.odd, l.line, l.rowid - b.first_rid + 1 as n from " ~ tmp ~ "lines as l join (select url, min(rowid) as first_rid from " ~ tmp ~ "lines group by url) as b using (url))" -%}
  {#- A line that isn't UTF-8 is not among them, but is reported. bad_end: it is the last one. -#}
  {%- set last = "coalesce(bad_line >= last_line + invalid and bad_line > " ~ f['skip'] ~ ", false)" -%}
  {%- set found = "(select * replace (lines + coalesce(invalid, 0) as lines, odd or invalid is not null as odd, case when " ~ last ~ " then not regexp_full_match(bad_text, " ~ record ~ ") else last_odd end as last_odd, case when " ~ last ~ " then bad_text else last_text end as last_text), " ~ last ~ " as bad_end from (select url, count(*) filter (ink and n > " ~ f['skip'] ~ ") as lines, coalesce(bool_or(odd and n > " ~ f['skip'] ~ "), false) as odd, arg_max(line, n) filter (ink) as last_text, coalesce(bool_or(odd and n <= " ~ f['skip'] ~ "), false) as odd_top, coalesce(max(n) filter (ink), 0) as last_line, coalesce(arg_max(odd and n > " ~ f['skip'] ~ ", n) filter (ink), false) as last_odd from " ~ lined ~ " group by url) left join (select s.file_path as url, count(distinct r.line) as invalid, max(r.line) as bad_line, trim(arg_max(r.csv_line, r.line), chr(13) || chr(10)) as bad_text from " ~ tmp ~ "unread_lines as r join " ~ tmp ~ "unread_lines_in as s using (scan_id, file_id) group by 1) using (url))" -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "unread_lines as from " ~ tmp ~ "unread; create or replace temp table " ~ tmp ~ "unread_lines_in as from " ~ tmp ~ "unread_in") -%}
  {%- set has_rejects = quoted and skip_errors -%}
  {%- set rejected = "select s.file_path as url, r.line, regexp_extract(r.csv_line, '[^\\r\\n]*[\\r\\n]*$') as last_text from " ~ tmp ~ "rejects" ~ suffix ~ " as r join " ~ tmp ~ "scans" ~ suffix ~ " as s using (scan_id, file_id)" if has_rejects else "select null::varchar as url, null::bigint as line, null::varchar as last_text where false" -%}
  {%- do run_query("create or replace temp table " ~ tmp ~ "inside as select ''::varchar as url, 0::bigint as more, 0::bigint as ends where false") -%}
  {%- set odd = mine ~ " and url in (select url from " ~ found ~ " where odd)" -%}
  {%- if quoted and run_query("select 1 from " ~ tmp ~ "plan where " ~ odd ~ " limit 1").rows | length -%}
    {#- Lines inside the values of each row: ends counts them all, more those that are not blank. A row with a
        byte that isn't UTF-8, maybe in a column that the model doesn't read, is only here with its text. -#}
    {%- set text = "concat_ws('|', " ~ columns | join(', ') ~ ")" -%}
    {%- do run_query(files | replace('%s', odd)) -%}
    {%- set count = "len(regexp_extract_all(%s, '(?:\\r\\n|\\r|\\n)(?:[^\\r\\n]|$)')), len(regexp_extract_all(%s, '\\r\\n|\\r|\\n'))" -%}
    {%- do run_query(_fi_drop_sql(tmp, ['unread', 'unread_in'])) -%}
    {%- do run_query("insert into " ~ tmp ~ "inside select filename, " ~ count | replace('%s', text) ~ " from read_csv(" ~ opts ~ reported ~ ")") -%}
    {%- do run_query("insert into " ~ tmp ~ "inside select url, more, null from (select distinct s.file_path as url, r.line, " ~ count | replace('%s', "trim(r.csv_line, chr(13) || chr(10))") | replace(', len(', ' as more, len(') ~ " as ends from " ~ tmp ~ "unread as r join " ~ tmp ~ "unread_in as s using (scan_id, file_id) where r.error_type::varchar = 'INVALID ENCODING')") -%}
  {%- endif -%}
  {%- set lost = run_query("select p.url, f.url is null, coalesce(f.lines, 0) - coalesce(t.n, 0) - coalesce(j.n, 0) - coalesce(i.more, 0), f.last_line, (f.last_odd or not f.bad_end and coalesce(i.last_ends, 0) > 0) and not coalesce(j.last_text = f.last_text, false), coalesce(i.last_ends, 0), " ~ _fi_open('p.url') ~ ", coalesce(t.n, 0), f.odd_top, f.bad_end
        from " ~ tmp ~ "plan as p left join " ~ found ~ " as f using (url)
        left join (select url, count(*) as n from " ~ tmp ~ table ~ " group by url) as t using (url)
        left join (select url, sum(more) as more, arg_max(ends, rowid) filter (ends is not null) as last_ends from " ~ tmp ~ "inside group by url) as i using (url)
        left join (select url, count(distinct line) as n, trim(arg_max(last_text, line), chr(13) || chr(10)) as last_text from (" ~ rejected ~ ") group by url) as j using (url)
        where " ~ some | replace('url not in', 'p.url not in')
        ~ " and (f.url is null or f.lines > coalesce(t.n, 0) + coalesce(j.n, 0) + coalesce(i.more, 0) or f.last_odd or f.odd_top or i.last_ends > 0)").rows -%}
  {%- for file in lost -%}
    {%- set ns = namespace(reject=none) -%}
    {%- if file[1] -%}
      {%- set ns.reject = 'the file was listed, but the server did not find it when it was read' -%}
    {%- elif file[8] -%}
      {%- set ns.reject = 'the header, or a line above it, opens a quote and does not close it' -%}
    {%- elif file[2] | int > 0 and not quoted -%}
      {%- set ns.reject = "the reader found no row in the file, though it has " ~ file[2] ~ " line(s) that are not blank" -%}
    {%- elif file[2] | int > 0 -%}
      {%- set ns.reject = "irregular quotes, probably one that is never closed: only " ~ file[7] ~ " row(s) could be read, and " ~ file[2] ~ " more line(s) would be lost" -%}
    {%- elif file[4] and (file[9] or not run_query("select regexp_full_match(string_agg(coalesce(line, ''), chr(10) order by n), " ~ record ~ ") from (select line, row_number() over () as n from " ~ lines | replace('%s', _fi_str(file[6])) | replace('%r', ', ignore_errors = true') ~ ") where n between " ~ (file[3] | int - file[5] | int) ~ " and " ~ file[3]).rows[0][0]) -%}
      {#- The last record isn't whole, and the reader didn't say so. (If it has several lines, the last
          one may look whole by itself.) -#}
      {%- set ns.reject = "a quote in the last record is never closed" -%}
    {%- endif -%}
    {%- if ns.reject -%}
      {%- if quoted and not file[1] -%}{%- set ns.reject = ns.reject ~ ". Correct the file, or send it uncompressed and smaller than exact_parser_max_mb: then only the bad row is rejected" -%}{%- endif -%}
      {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = " ~ _fi_str(ns.reject) ~ " where url = " ~ _fi_str(file[0]) ~ "; delete from " ~ tmp ~ table ~ " where url = " ~ _fi_str(file[0])) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- do run_query(_fi_drop_sql(tmp, ['lines', 'inside', 'unread', 'unread_in', 'unread_lines', 'unread_lines_in'])) -%}
{%- endmacro %}

{# Parse the files of a batch into temp tables. Returns the SELECT statements whose union is the
   stage (metadata_* columns, c1..cN, __fi_error). Row numbers come from the rowid of the temp
   tables: their insertion order is file order, and read_csv has no row number of its own. #}
{% macro _fi_read_batch(tmp, batch, f, grammar, width, json_paths, max_exact_bytes, min_fast_bytes, slices, skip_errors, h=none, told=[]) -%}
  {%- set sources = [] -%}
  {%- set names = [] -%}{%- for i in range(1, width + 1) -%}{%- do names.append('c' ~ i) -%}{%- endfor -%}
  {%- set meta = "p.file_name as metadata_filename, %s as metadata_file_row_number, p.content_key as metadata_file_content_key, p.last_modified as metadata_file_last_modified, p.scan_time as metadata_start_scan_time" -%}
  {%- set no_files = "select null::varchar as metadata_filename, null::bigint as metadata_file_row_number, null::varchar as metadata_file_content_key, null::timestamp as metadata_file_last_modified, null::timestamptz as metadata_start_scan_time" -%}

  {#- Small files are read whole and classified. The reader that then parses them finds them in DuckDB's
      cache of remote files. Compressed files are left to DuckDB's readers. -#}
  {%- set small = "batch = " ~ batch ~ " and reject is null and size <= " ~ max_exact_bytes ~ " and not regexp_matches(url, '[.](gz|zst|bz2)$')" -%}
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
    {%- do _fi_read_text(create, files, n_small, slices, _fi_convert_text(f) if f['latin1'] else "try(decode(content))", parser, keep, header, columns, f) -%}
    {%- if not f['latin1'] -%}
      {%- set invalid = "select url, size from " ~ tmp ~ "plan where url in (select url from " ~ tmp ~ "text where body is null and parser in ('exact', 'invalid'))" -%}
      {%- set n_invalid = run_query("select count(*) from (" ~ invalid ~ ")").rows[0][0] | int -%}
      {%- if n_invalid -%}
        {%- do _fi_read_text("create or replace temp table " ~ tmp ~ "converted as", invalid, n_invalid, slices, _fi_convert_text(f), json_parser if f['type'] == 'json' else "'exact'", keep, header, columns, f) -%}
        {%- do run_query("delete from " ~ tmp ~ "text where url in (select url from " ~ tmp ~ "converted); insert into " ~ tmp ~ "text by name select * from " ~ tmp ~ "converted; drop table " ~ tmp ~ "converted") -%}
      {%- endif -%}
    {%- endif -%}
    {%- do _fi_skip_changed(tmp, "select url, size, last_modified from " ~ tmp ~ "text") -%}
    {%- do run_query("update " ~ tmp ~ "plan as p set parser = t.parser from " ~ tmp ~ "text as t where p.url = t.url") -%}
    {%- if f['type'] == 'csv' and f['skip'] -%}
      {%- do run_query("update " ~ tmp ~ "plan set parser = null, reject = 'the header, or a line above it, contains a carriage return: some lines of the file end in CR, others in LF' where url in (select url from " ~ tmp ~ "text where stray); delete from " ~ tmp ~ "text where stray") -%}
    {%- endif -%}
  {%- endif -%}
  {%- if n_large -%}
    {%- do run_query("update " ~ tmp ~ "plan set parser = " ~ ("'json_stream'" if f['type'] == 'json' else "'large'") ~ " where batch = " ~ batch ~ " and parser is null and reject is null and not (" ~ small ~ ")") -%}
  {%- endif -%}
  {#- read_blob says nothing about a name it doesn't find. A file nobody read must not count as loaded. -#}
  {%- do run_query("update " ~ tmp ~ "plan set reject = 'the file was listed, but the server did not find it when it was read' where batch = " ~ batch ~ " and parser is null and reject is null") -%}
  {%- set maps = _fi_read_headers(tmp, batch, f, h, grammar, width, told, slices) if h else {0: range(1, width + 1) | list} -%}
  {%- set parsers = {} -%}
  {%- for r in run_query("select parser, count(*) from " ~ tmp ~ "plan where batch = " ~ batch ~ " group by parser").rows -%}{%- do parsers.update({r[0]: r[1] | int}) -%}{%- endfor -%}

  {%- set file_list = "set variable fi_files = (select list(" ~ _fi_open('url') ~ " order by last_modified, url) from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser in (%s))" -%}
  {#- With header_columns, files that need another mapping of fields to columns are read in a group of their own. -#}
  {%- set numbered = " from (select *, rowid as rid from " ~ tmp ~ "%s) as r join (select url, min(rowid) as first_rid from " ~ tmp ~ "%s group by url) as b using (url) join " ~ tmp ~ "plan as p using (url)" -%}

  {%- if f['type'] == 'json' -%}
    {%- set paths = [] -%}{%- for p in json_paths -%}{%- do paths.append(_fi_str(p)) -%}{%- endfor -%}
    {%- set fields = " ->> [" ~ paths | join(', ') ~ "]" if paths else " ->> ['$']" -%}
    {%- if parsers.get('json_lines') or parsers.get('json_document') -%}
      {%- do run_query("create temp table " ~ tmp ~ "rec as select url, unnest(l) as r, generate_subscripts(l, 1) as line from (select url, case parser when 'json_document' then [body] else string_split(body, chr(10)) end as l from "
            ~ tmp ~ "text where body is not null)") -%}
      {%- do run_query(_fi_drop_sql(tmp, ['text'])) -%}
      {#- Unnesting runs on one thread, so everything else happens here. -#}
      {%- set not_blank = " where trim(r, chr(9) || chr(13) || ' ') <> ''" -%}
      {%- set parsed_rec = "select *, c1" ~ fields ~ " as __fi_j from (select url, ok, case when ok then r end::json as c1, row_number() over (partition by url order by line) as row_no from (select *, json_valid(r) as ok from " ~ tmp ~ "%s" ~ not_blank ~ "))" -%}
      {%- do run_query("create temp table " ~ tmp ~ "exact as " ~ parsed_rec | replace('%s', 'rec')) -%}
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
        {%- do run_query("delete from " ~ tmp ~ "exact where url in (select url from " ~ tmp ~ "joined); insert into " ~ tmp ~ "exact by name " ~ parsed_rec | replace('%s', 'joined') ~ "; drop table " ~ tmp ~ "joined") -%}
      {%- endif -%}
      {%- do sources.append("select " ~ meta | replace('%s', 'r.row_no') ~ ", r.c1, r.__fi_j, case when not r.ok then 'invalid JSON' end as __fi_error from " ~ tmp ~ "exact as r join " ~ tmp ~ "plan as p using (url)") -%}
    {%- endif -%}
    {%- if parsers.get('json_stream') -%}
      {%- do run_query(file_list | replace('%s', "'json_stream'")) -%}
      {%- do run_query("create temp table " ~ tmp ~ "large as select filename as url, json as c1, json" ~ fields ~ " as __fi_j from read_json_objects(getvariable('fi_files'), format = 'unstructured', filename = true, hive_partitioning = false, maximum_object_size = 134217728)") -%}
      {%- do _fi_check_unchecked(tmp, batch, "'json_stream'", 0, 'large', f, none, none, '', skip_errors) -%}
      {%- do sources.append("select " ~ meta | replace('%s', 'r.rid - b.first_rid + 1') ~ ", r.c1, r.__fi_j, null::varchar as __fi_error" ~ numbered | replace('%s', 'large')) -%}
    {%- endif -%}
    {{ return({'sources': sources or [no_files ~ ", null::json as c1, null::varchar[] as __fi_j, null::varchar as __fi_error where false"], 'rejects': none, 'used': []}) }}
  {%- endif -%}

  {%- set quoted_nulls = f['null_if'] == [''] -%}
  {%- set opts = "getvariable('fi_files'), auto_detect = false, header = false, skip = " ~ f['skip'] ~ ", delim = " ~ _fi_str(f['delimiter'])
        ~ ", quote = " ~ _fi_str(f['quote']) ~ ", escape = " ~ _fi_str(f['quote']) ~ ", nullstr = '', allow_quoted_nulls = " ~ quoted_nulls | lower
        ~ ", null_padding = true, parallel = false, filename = true, hive_partitioning = false" -%}
  {%- set values = [] -%}
  {%- set rejects = [] -%}
  {%- set used = [] -%}
  {%- for map_id, fields in maps.items() -%}
    {%- set group = {} -%}
    {%- for r in run_query("select parser, count(*) from " ~ tmp ~ "plan where batch = " ~ batch ~ " and parser is not null and map_id = " ~ map_id ~ " group by parser").rows -%}{%- do group.update({r[0]: r[1] | int}) -%}{%- endfor -%}
    {%- set suffix = '' if map_id == 0 else '_' ~ map_id -%}
    {%- set group_files = file_list | replace("(%s))", "(%s) and map_id = " ~ map_id ~ ")") -%}
    {%- set columns = [] -%}{%- for i in range(1, fields | max + 1) -%}{%- do columns.append('c' ~ i) -%}{%- endfor -%}
    {%- set columns = columns or ['c1'] -%}
    {%- set values = [] -%}
    {%- for i in fields -%}
      {%- set v = 'r.c' ~ i -%}
      {%- if f['trim'] -%}{%- set v = "case when p.parser <> 'fast' then trim(" ~ v ~ ", ' ') else " ~ v ~ " end" -%}{%- endif -%}
      {%- do values.append(((_fi_null_if(v, f) if f['trim'] or not quoted_nulls else v) if i else 'null::varchar') ~ ' as c' ~ loop.index) -%}
    {%- endfor -%}

    {%- if group.get('fast') or group.get('fast_trim') -%}
      {#- strict_mode = false so that extra columns are dropped; the files are known to be regular. -#}
      {%- set cols = [] -%}{%- for c in columns -%}{%- do cols.append("'" ~ c ~ "': 'VARCHAR'") -%}{%- endfor -%}
      {%- set table = 'fast' ~ suffix -%}{%- do used.append(table) -%}
      {%- do run_query(group_files | replace('%s', "'fast', 'fast_trim'")) -%}
      {%- do run_query("create temp table " ~ tmp ~ table ~ " as select filename as url, " ~ columns | join(', ') ~ " from read_csv(" ~ opts ~ ", strict_mode = false, columns = {" ~ cols | join(', ') ~ "})") -%}
      {%- do _fi_check_unchecked(tmp, batch, "'fast', 'fast_trim'", map_id, table, f, none, none, suffix, skip_errors) -%}
      {%- do sources.append("select " ~ meta | replace('%s', 'r.rid - b.first_rid + 1') ~ ", " ~ values | join(', ') ~ ", null::varchar as __fi_error" ~ numbered | replace('%s', table)) -%}
    {%- endif -%}

    {%- if group.get('large') -%}
      {#- Not checked: DuckDB's strict reader, which rejects malformed rows instead of
          guessing. Strict also means a row wider than the declared columns fails, so declare spares. -#}
      {%- set cols = [] -%}{%- for i in range(1, [columns | length, width] | max + 201) -%}{%- do cols.append("'c" ~ i ~ "': 'VARCHAR'") -%}{%- endfor -%}
      {%- set table = 'large' ~ suffix -%}{%- do used.append(table) -%}
      {%- do run_query("drop table if exists " ~ tmp ~ "rejects" ~ suffix ~ "; drop table if exists " ~ tmp ~ "scans" ~ suffix) -%}
      {%- do run_query(group_files | replace('%s', "'large'")) -%}
      {%- set strict = opts ~ ", strict_mode = true, columns = {" ~ cols | join(', ') ~ "}" ~ (", encoding = 'latin-1'" if f['latin1'] else '') -%}
      {%- do run_query("create temp table " ~ tmp ~ table ~ " as select filename as url, " ~ columns | join(', ') ~ " from read_csv(" ~ strict
            ~ (", ignore_errors = true, store_rejects = true, rejects_table = '" ~ tmp ~ "rejects" ~ suffix ~ "', rejects_scan = '" ~ tmp ~ "scans" ~ suffix ~ "'" if skip_errors else '') ~ ")") -%}
      {%- set all = [] -%}{%- for i in range(1, cols | length + 1) -%}{%- do all.append('c' ~ i) -%}{%- endfor -%}
      {%- do _fi_check_unchecked(tmp, batch, "'large'", map_id, table, f, strict, all, suffix, skip_errors) -%}
      {#- The two things this parser can't do like the others must not go unnoticed. -#}
      {%- set note = '' -%}
      {%- if f['trim'] -%}
        {%- set blanks = [] -%}{%- for i in fields if i -%}{%- do blanks.append("c" ~ i ~ " <> trim(c" ~ i ~ ", ' ')") -%}{%- endfor -%}
        {%- set n_blanks = run_query("select count(*) from " ~ tmp ~ table ~ " where " ~ (blanks | join(' or ') or 'false')).rows[0][0] | int -%}
        {%- if n_blanks -%}{%- set note = "; trim_space trimmed " ~ n_blanks ~ " row(s) in them, also where the blanks were inside quotes and should have stayed" -%}{%- endif -%}
      {%- endif -%}
      {{ log(model.name ~ ": WARNING: " ~ group['large'] ~ " file(s), compressed or over " ~ max_exact_bytes // 1000000 ~ " MB (exact_parser_max_mb), were read without checking the width of their rows (parser = 'large' in the ledger)" ~ note, info=True) }}
      {#- One small request for each file this big, to see whether it changed while it was read. -#}
      {%- set big = run_query("select " ~ _fi_open('url') ~ " from " ~ tmp ~ "plan where batch = " ~ batch ~ " and map_id = " ~ map_id ~ " and parser = 'large' and size > " ~ max_exact_bytes).rows -%}
      {%- if big | length -%}
        {%- set urls = [] -%}{%- for file in big -%}{%- do urls.append(_fi_str(file[0])) -%}{%- endfor -%}
        {%- do _fi_skip_changed(tmp, "select filename as url, size, last_modified from read_blob([" ~ urls | join(', ') ~ "])") -%}
      {%- endif -%}
      {%- do sources.append("select " ~ meta | replace('%s', 'r.rid - b.first_rid + 1') ~ ", " ~ values | join(', ') ~ ", null::varchar as __fi_error" ~ numbered | replace('%s', table)) -%}
      {%- if skip_errors -%}
        {%- do rejects.append("select s.file_path as url, r.line, r.error_type from " ~ tmp ~ "rejects" ~ suffix ~ " as r join " ~ tmp ~ "scans" ~ suffix ~ " as s using (scan_id, file_id) where s.file_path in (select url from " ~ tmp ~ "plan where reject is null)") -%}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}

  {%- if parsers.get('exact') -%}
    {#- A record is the longest well-formed one, else the rest of the line, which is rejected. -#}
    {%- set body = "ltrim(body, chr(65279))" -%}
    {%- if f['skip'] -%}{%- set body = "regexp_replace(body, '^(?:[^\\n]*(?:\\n|$)){" ~ f['skip'] ~ "}', '')" -%}{%- endif -%}
    {%- do run_query("create temp table " ~ tmp ~ "rec as select url, unnest(l) as r, generate_subscripts(l, 1) as row_no from (select url, regexp_extract_all(" ~ body ~ ", "
          ~ _fi_str(grammar['record'] ~ '|[^\\n]*\\n?') ~ ") as l from " ~ tmp ~ "text where body is not null" ~ (" and url in (select url from " ~ tmp ~ "plan where parser = 'exact')" if h else '') ~ ")") -%}
    {%- do run_query(_fi_drop_sql(tmp, ['text'])) -%}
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
        {%- set by_width = [] -%}{%- set widths = [] -%}
        {%- for row in rows -%}{%- do widths.append(row['width']) -%}{%- do by_width.append(" when len(f) = " ~ row['width'] ~ " then list_select(f, " ~ row['map'] ~ ")") -%}{%- endfor -%}
        {%- do run_query("create temp table " ~ tmp ~ table ~ " as select url, row_no, "
              ~ ("coalesce(error, case when len(f) not in (width, " ~ widths | join(', ') ~ ") then 'the row has ' || len(f) || ' fields, the header ' || width end) as error" if rows else "error") ~ ", "
              ~ ("case when error is null and len(f) <> width then len(f) end as other_width, " if h else '') ~ exact_values | join(', ') ~ " from (select *"
              ~ (", case when width is null or len(f) = width then " ~ ("f" if map_id == 0 else "list_select(f, " ~ fields ~ ")") ~ by_width | join('') ~ " end as g" if rows else '') ~ " from (select url, row_no, " ~ ("width, " if h else '')
              ~ "case when contains(r, chr(1114111)) then 'invalid UTF-8' when not regexp_full_match(r, " ~ _fi_str(grammar['record']) ~ ") then 'malformed quoted field' end as error, "
              ~ "regexp_matches(r, " ~ _fi_str((' ' if not f['quote'] else '[^' ~ _fi_rx(f['quote']) ~ ' ] +') ~ '\\r\\n?$') ~ ") as open_end, "
              ~ "regexp_extract_all(" ~ _fi_str(f['delimiter']) ~ " || regexp_replace(r, '\\r?\\n?$', ''), " ~ _fi_str(_fi_rx(f['delimiter']) ~ '(' ~ grammar['field'] ~ ')') ~ ", 1) as f from "
              ~ tmp ~ "rec" ~ (" join (" ~ mine | replace('select url', 'select url, width') ~ ") using (url)" if h else '') ~ " where not regexp_full_match(r, '\\r?\\n?')))") -%}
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
  {%- set none_left = [] -%}{%- for c in names -%}{%- do none_left.append("null::varchar as " ~ c) -%}{%- endfor -%}
  {{ return({'sources': sources or [no_files ~ ", " ~ none_left | join(', ') ~ ", null::varchar as __fi_error where false"], 'used': used,
             'rejects': "select url, count(distinct line) as n, 'line ' || min(line) || ': ' || arg_min(error_type::varchar, line) as first_error from (" ~ rejects | join(' union all ') ~ ") group by 1" if rejects else none}) }}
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
  {%- set parsed = _fi_parse_model(sql, stage_columns, f['type'] == 'json', listed) -%}
  {%- set header = _fi_header_config(f, parsed, listed) -%}
  {%- set told = [] -%}  {#- layouts described in the log -#}
  {%- set stub = [] -%}
  {%- for i in range(1, parsed['width'] + 1) -%}{%- do stub.append("null::" ~ ('json' if f['type'] == 'json' else 'varchar') ~ " as c" ~ i) -%}{%- endfor -%}
  {%- for column in parsed['named'].values() -%}{%- for name in column['spelled'] -%}{%- do stub.append("null::varchar as " ~ adapter.quote(name)) -%}{%- endfor -%}{%- endfor -%}
  {%- if f['type'] == 'json' and parsed['width'] > 1 -%}{{ exceptions.raise_compiler_error("file_ingest: a JSON document has one column, c1") }}{%- endif -%}
  {%- set empty_sql = sql | replace('__file_ingest_stage__', "(select null::varchar as metadata_filename, null::bigint as metadata_file_row_number, null::varchar as metadata_file_content_key, null::timestamp as metadata_file_last_modified, null::timestamptz as metadata_start_scan_time, " ~ stub | join(', ') ~ " where false)") -%}
  {%- set src = [] -%}
  {%- for r in run_query("describe " ~ empty_sql).rows -%}{%- do src.append({'name': r[0], 'type': r[1]}) -%}{%- endfor -%}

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
    {%- if existing is not none and not existing.is_table -%}{{ drop_relation_if_exists(existing) }}{%- endif -%}
    {%- do prelude.append("create or replace table " ~ target_relation ~ " as select * from (" ~ empty_sql ~ ") limit 0") -%}
  {%- else -%}
    {%- if generation is none and run_query("select 1 from " ~ target_relation ~ " limit 1") | length -%}
      {{ exceptions.raise_compiler_error("file_ingest: " ~ target_relation ~ " has rows but no ledger, so loading would duplicate them. Run `dbt run-operation file_ingest_seed --args '{models: ["
           ~ model.name ~ "]}'` to mark its files as loaded, or use --full-refresh to load everything again.") }}
    {%- endif -%}
    {%- do _fi_sync_schema(target_relation, src, mode, config.get('drop_removed_columns', default=false)) -%}
  {%- endif -%}
  {%- set generation = generation or invocation_id ~ ':' ~ key -%}

  {#- List. read_blob takes size and last_modified from the listing: no request per file unless
      content is selected. The literal start of the pattern narrows the listing; list_glob does it by
      hand. PATTERN semantics: the whole path below location has to match. -#}
  {%- set globs = [] -%}
  {%- if config.get('list_glob') -%}
    {%- do globs.append(location ~ config.get('list_glob')) -%}
  {%- else -%}
    {%- set lit = modules.re.match('^\\^?([A-Za-z0-9_/=-]*)(.?)', file_pattern or '') -%}
    {%- set prefix = lit.group(1) if '|' not in modules.re.sub('\\([^()]*\\)', '', file_pattern or '') else '' -%}
    {%- set prefix = prefix[:-1] if lit.group(2) in ('*', '?', '{', '+') else prefix -%}
    {%- if prefix -%}{%- do globs.append(location ~ prefix ~ '*') -%}{%- do globs.append(location ~ prefix ~ '*/**') -%}
    {%- else -%}{%- do globs.append(location ~ '**') -%}{%- endif -%}
  {%- endif -%}
  {%- set glob_list = [] -%}{%- for g in globs -%}{%- do glob_list.append(_fi_str(g)) -%}{%- endfor -%}
  {%- set ci = file_ingest_newest_files() if config.get('ci_mode_enabled', default=true) else none -%}
  {#- The typed empty branch: with no files at all, read_blob has no size or last_modified columns. -#}
  {%- set listing = " union all by name select * from read_blob([" ~ glob_list | join(', ') ~ "], allow_empty = true)" -%}
  {%- do run_query("drop table if exists " ~ tmp ~ "plan") -%}
  {%- do run_query("create temp table " ~ tmp ~ "plan as
      with listed as (
        select distinct filename as url, regexp_replace(filename, '^[a-z0-9]+://[^/]+/', '') as file_name, size, last_modified at time zone 'UTC' as last_modified
        from (select null::varchar as filename, null::bigint as size, null::timestamptz as last_modified where false" ~ (listing if not flags.EMPTY else '') ~ ")
        where size > 0 and not ends_with(filename, '/')" ~ (" and regexp_full_match(substr(filename, " ~ (location | length + 1) ~ "), " ~ _fi_str(file_pattern) ~ ", 's')" if file_pattern else '') ~ "
      ), candidates as (
        select * from listed" ~ (" where last_modified >= " ~ _fi_str(ci['since']) ~ "::timestamp order by last_modified desc, url limit " ~ ci['limit'] | int if ci else '') ~ "
      ), pending as (
        select * from candidates as c where not exists (
          select 1 from " ~ ledger ~ " as l where l.target = " ~ _fi_str(key) ~ " and l.generation = " ~ _fi_str(generation) ~ " and l.event in ('load', 'seed') and l.file_name = c.file_name
            and (l.last_modified is null or date_trunc('second', l.last_modified) = date_trunc('second', c.last_modified))
            and (l.file_size is null or l.file_size = c.size))
      ), running as (
        select *, sum(size) over w - size as bytes_before, row_number() over w - 1 as files_before from pending window w as (order by last_modified, url)
      )
      select url, file_name, size, last_modified, md5(file_name || '|' || size || '|' || last_modified) as content_key, now() as scan_time,
             dense_rank() over (order by bytes_before // " ~ settings['batch_max_mb'] * 1000000 ~ ", files_before // " ~ settings['batch_max_files'] ~ ") as batch, null::varchar as parser, null::varchar as layout, 0 as map_id, null::int as width,
             case when contains(url, '://') and contains(url, '\\') then 'the name of the file has a backslash, and the server can''t open such a name; rename the file' end as reject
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
  {%- set totals = namespace(loaded=0, rejected=0, recorded=current['id']) -%}  {#- recorded: the generation the ledger is on -#}
  {%- if batches == 0 and prelude -%}
    {%- if current['files'] -%}{%- do prelude.append(_fi_start_row_sql(ledger, key, generation)) -%}{%- endif -%}
    {%- do run_query(begin ~ prelude | join('; ') ~ commit) -%}
  {%- endif -%}
  {%- for batch in range(1, batches + 1) -%}
    {#- Temp tables live in memory, so each goes as soon as it has been used. -#}
    {%- do run_query(_fi_drop_sql(tmp, ['text', 'fast', 'large', 'rec', 'exact', 'out', 'lines', 'inside', 'unread', 'unread_in', 'unread_lines', 'unread_lines_in'])) -%}
    {%- set slices = settings['read_slices'] or run_query("select greatest(16, current_setting('threads')::bigint)").rows[0][0] -%}
    {%- set read = _fi_read_batch(tmp, batch, f, grammar, parsed['width'], parsed['paths'], ([settings['exact_parser_max_mb'], 64] | min if f['type'] == 'json' else settings['exact_parser_max_mb']) * 1000000, settings['fast_parser_min_kb'] * 1000, slices | int, skip_errors, header, told) -%}
    {%- do _fi_tell_rejects(tmp, batch) -%}
    {%- do run_query("create temp table " ~ tmp ~ "out as select __fi_file, __fi_row, case when __fi_error is not null then __fi_error " ~ failed | join(' ') ~ " end as __fi_error, " ~ outer | join(', ')
          ~ " from (select metadata_filename as __fi_file, metadata_file_row_number as __fi_row, __fi_error, " ~ inner | join(', ')
          ~ " from (" ~ read['sources'] | join(' union all ') ~ ") as " ~ adapter.quote(parsed['alias']) ~ ")") -%}
    {%- do run_query(_fi_drop_sql(tmp, ['text', 'rec'] + read['used'])) -%}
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
        each run tries them again, and records them again only if the reason changed. -#}
    {%- set new_reject = "p.reject is not null and not exists (select 1 from " ~ ledger ~ " as l where l.target = " ~ _fi_str(key) ~ " and l.generation = " ~ _fi_str(generation)
          ~ " and l.event = 'reject' and l.file_name = p.file_name and l.last_modified = p.last_modified and l.file_size = p.size and l.first_error = p.reject)" -%}
    {%- set n = run_query("select count(*) filter (p.reject is null), count(*) filter (" ~ new_reject ~ ") from " ~ tmp ~ "plan as p where p.batch = " ~ batch).rows[0] -%}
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
          coalesce(p.reject, {{ 'coalesce(j.first_error, o.first_error)' if read['rejects'] else 'o.first_error' }}) as first_error, p.parser,{{ ' p.layout,' if header }} now() at time zone 'UTC' as loaded_at, {{ _fi_str(invocation_id) }} as invocation_id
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
  {%- if totals.rejected -%}
    {{ log(model.name ~ ": WARNING: " ~ totals.rejected ~ " row(s) rejected, " ~ totals.loaded ~ " loaded; see rows_rejected and first_error in " ~ ledger, info=True) }}
  {%- endif -%}
  {%- do run_query(_fi_drop_sql(tmp, ['plan', 'text', 'fast', 'large', 'rec', 'exact', 'out', 'rejects', 'scans'])) -%}
  {%- call statement('main') -%} select {{ totals.loaded }} as rows_loaded, {{ totals.rejected }} as rows_rejected {%- endcall -%}

  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {%- do apply_grants(target_relation, config.get('grants'), should_revoke=false) -%}
  {%- do persist_docs(target_relation, model) -%}
  {{ adapter.commit() }}
  {{ run_hooks(post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target_relation]}) }}
{%- endmaterialization %}

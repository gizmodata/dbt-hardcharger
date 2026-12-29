"""A throwaway dbt project for the file_ingest tests, on the suite's Hardcharger server.

Most tests read files from a directory of this machine: the server runs here too, and a file's
modification time can be set there. test_object_store.py loads the same way from S3.
Every test that uses ``p`` runs twice, on a native DuckDB database and on DuckLake.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from collections.abc import Callable
from pathlib import Path

import pytest
from dbt.adapters.factory import reset_adapters
from dbt.cli.main import dbtRunner

from tests.conftest import DATABASE, Server

MACRO = (
    Path(__file__).resolve().parents[3]
    / "dbt/include/hardcharger/macros/materializations/file_ingest.sql"
)
LAKE = "file_ingest_lake"


class Project:
    """A dbt project with its own schema and its own directory of files."""

    def __init__(self, server: Server, directory: Path, catalog: str, location: str | None = None):
        self.server, self.dir, self.catalog = server, directory / "project", catalog
        self.is_lake = catalog == LAKE
        self.schema = "fi_t" + uuid.uuid4().hex[:10]
        self.host = directory / "files"
        self.location = location or str(self.host)
        self.host.mkdir()
        self.conn = server.connect(autocommit=True)
        self.output = ""
        for name in ("models", "macros"):
            (self.dir / name).mkdir(parents=True)
        self.settings(on_run_start=["{{ file_ingest_setup() }}"])
        target = server.profile(database=catalog, schema=self.schema, threads=8)
        profiles = {"fi": {"target": "t", "outputs": {"t": target}}}
        (self.dir / "profiles.yml").write_text(data=json.dumps(obj=profiles))

    def settings(self, *, on_run_start: list[str]) -> None:
        project = {
            "name": "fi",
            "version": "1.0",
            "profile": "fi",
            "flags": {"send_anonymous_usage_stats": False},
            "on-run-start": on_run_start,
            # The tests' files are tiny: send them to DuckDB's reader too, as large ones would be.
            "vars": {"file_ingest_fast_parser_min_kb": 0},
        }
        (self.dir / "dbt_project.yml").write_text(data=json.dumps(obj=project))

    def file(self, name: str, content: str | bytes, /, *, mtime: int | None = None) -> None:
        path = self.host / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data=content if isinstance(content, bytes) else content.encode())
        if mtime:
            os.utime(path=path, times=(mtime, mtime))

    def model(self, name: str, select: str, /, *, folder: str | None = None, **config) -> None:
        config = {
            "materialized": "file_ingest",
            "location": f"{self.location}/{folder or name}/",
            "on_load_error": "skip_row",
            **config,
        }
        args = ", ".join(f"{key}={value!r}" for key, value in config.items())
        (self.dir / "models" / f"{name}.sql").write_text(
            data=f"{{{{ config({args}) }}}}\n"
            f"SELECT {select}\nFROM {{{{ external_stage() }}}} AS s\n"
        )

    def change_macro(self, *texts: str) -> None:
        """Run with a changed copy of the materialization: a project's own macros come first.
        texts: the old and the new one of each change."""
        text = MACRO.read_text()
        for old, new in zip(texts[::2], texts[1::2], strict=True):
            assert text.count(old) == 1, old
            text = text.replace(old, new)
        (self.dir / "macros/file_ingest.sql").write_text(data=text)

    def restore_macro(self) -> None:
        (self.dir / "macros/file_ingest.sql").unlink()

    def dbt(
        self, *args: str, ok: bool = True, at: str = "", action: Callable[[], object] | None = None
    ) -> str:
        """Run dbt. At the first message of model m with the text ``at``, action is called."""
        lines: list[str] = []
        waiting = [action] if action else []

        def listen(event) -> None:
            lines.append(event.info.msg)
            if waiting and event.info.msg.startswith("m: ") and at in event.info.msg:
                waiting.pop()()

        runner = dbtRunner(callbacks=[listen])
        where = ["--project-dir", str(self.dir), "--profiles-dir", str(self.dir), "--quiet"]
        result = runner.invoke(args=[*args, *where])
        self.output = "\n".join(lines)
        assert result.exception is None, result.exception
        assert result.success is ok, self.output[-6000:]
        assert not waiting, f"no message with {at!r}"
        return self.output

    def run(self, *args: str, ok: bool = True, **between) -> str:
        return self.dbt("run", *args, ok=ok, **between)

    def run_apart(self, *args: str) -> None:
        """dbt run in another process, for use while this one is in a run. It may fail."""
        where = [f"--project-dir={self.dir}", f"--profiles-dir={self.dir}"]
        where += [f"--target-path={self.dir}/target2", f"--log-path={self.dir}/logs2"]
        code = "from dbt.cli.main import cli; cli()"
        subprocess.run(
            args=[sys.executable, "-c", code, "run", *args, *where],
            check=False,
            capture_output=True,
            timeout=120,
        )

    def q(self, sql: str, /) -> list:
        """Rows of a query, in which @ stands for the project's schema."""
        with self.conn.cursor() as cursor:
            cursor.execute(operation=sql.replace("@", f"{self.catalog}.{self.schema}."))
            return cursor.fetchall()

    def ledger(
        self, model: str, columns: str = "rows_loaded, rows_rejected, first_error", /
    ) -> dict:
        """{file name without directories: columns} for the current generation of a model."""
        target = f"target = '{self.schema}.{model}'"
        newest = f"(select arg_max(generation, loaded_at) from @file_ingest_ledger where {target})"
        rows = self.q(
            f"select file_name, {columns} from @file_ingest_ledger where {target} "
            f"and event <> 'start' and generation = {newest} order by loaded_at"
        )
        return {row[0].rsplit("/", 1)[1]: row[1:] for row in rows}

    def rejects(self, model: str = "m", /) -> list:
        return self.q(
            "select parse_filename(file_name), first_error from @file_ingest_ledger "
            f"where event = 'reject' and target like '%.{model}' order by all"
        )

    def close(self) -> None:
        self.q(f"drop schema if exists {self.catalog}.{self.schema} cascade")
        self.conn.close()
        # dbtRunner leaves its adapter registered, and the next dbt project of this process would
        # get it instead of one of its own.
        reset_adapters()


@pytest.fixture(scope="session")
def lake(hardcharger_server, tmp_path_factory) -> str:
    """A DuckLake catalog on the test server."""
    directory = tmp_path_factory.mktemp("file-ingest-lake")
    with hardcharger_server.connect(autocommit=True) as conn, conn.cursor() as cursor:
        cursor.execute(
            operation=f"ATTACH IF NOT EXISTS 'ducklake:{directory}/meta.ducklake' AS {LAKE} "
            f"(DATA_PATH '{directory}/data/')"
        )
        # Every INSERT becomes a data file, as on a lake that doesn't inline small ones.
        cursor.execute(operation=f"CALL {LAKE}.set_option('data_inlining_row_limit', 0)")
    return LAKE


@pytest.fixture(params=["native", "lake"])
def p(request, hardcharger_server, lake, tmp_path):
    project = Project(
        server=hardcharger_server,
        directory=tmp_path,
        catalog=DATABASE if request.param == "native" else lake,
    )
    yield project
    project.close()

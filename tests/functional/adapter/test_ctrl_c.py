"""Ctrl-C stops the running statement on the server, not only in dbt."""

import signal
import subprocess
import sys
import time

import pytest

SLOW = """
{{ config(materialized="table") }}
select count(*) as n from range(3000000000000) t(i) where hash(i) = 1
"""
RUNNING = """
select count(*) from hardcharger_sessions()
 where running and session_id <> hardcharger_current_session()
"""


def wait_for(condition, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.2)
    return False


class TestCtrlC:
    @pytest.fixture(scope="class")
    def models(self):
        return {"slow.sql": SLOW}

    def test_ctrl_c_stops_the_statement(self, project, tmp_path):
        def running():
            return project.run_sql(RUNNING, fetch="one")[0]

        def sent():
            # dbt logs a statement before it sends it. A running session alone can also be one
            # of dbt's own short queries at the start, and then there is no model to cancel.
            log = tmp_path / "dbt.log"
            return log.exists() and "range(3000000000000)" in log.read_text(errors="replace")

        process = subprocess.Popen(
            args=[
                sys.executable,
                "-c",
                "from dbt.cli.main import cli; cli()",
                "run",
                "--project-dir",
                str(project.project_root),
                "--profiles-dir",
                str(project.profiles_dir),
                "--log-path",
                str(tmp_path),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            # A suite started in the background ignores Ctrl-C, and so would dbt.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        )
        try:
            assert wait_for(condition=lambda: sent() and running() == 1, seconds=60), (
                "never started"
            )
            process.send_signal(signal.SIGINT)
            assert wait_for(condition=lambda: running() == 0, seconds=15), "still running"
            output, _ = process.communicate(timeout=30)
            assert process.returncode != 0
            assert "CANCEL" in output
        finally:
            process.kill()

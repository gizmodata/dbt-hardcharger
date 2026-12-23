"""Stopping a run: Ctrl-C reaches dbt's main thread, and the statements it runs are cancelled."""

import signal
import subprocess
import sys
from types import SimpleNamespace

import pytest

import dbt.adapters.hardcharger  # noqa: F401
from dbt.adapters.hardcharger.connections import HardchargerConnectionManager


class Cursor:
    def __init__(self, error=None):
        self.cancelled = 0
        self.error = error

    def adbc_cancel(self):
        self.cancelled += 1
        if self.error:
            raise self.error


def cancel(handle):
    HardchargerConnectionManager.cancel(
        SimpleNamespace(), connection=SimpleNamespace(handle=handle, name="model.x")
    )


def test_cancel_reaches_every_cursor_even_when_one_fails():
    cursors = [Cursor(), Cursor(error=RuntimeError("closed")), Cursor()]
    cancel(handle=SimpleNamespace(_cursors=cursors))
    assert [cursor.cancelled for cursor in cursors] == [1, 1, 1]


def test_cancel_of_a_closed_connection_is_harmless():
    cancel(handle=None)


WAIT = """
import queue, signal, threading, time
import dbt.adapters.hardcharger
{sabotage}
items, main, start = queue.Queue(), threading.main_thread().ident, time.monotonic()
threading.Thread(target=lambda: (time.sleep(5), items.put(1)), daemon=True).start()
threading.Thread(
    target=lambda: (time.sleep(0.5), signal.pthread_kill(main, signal.SIGINT)), daemon=True
).start()
try:
    items.get()
except KeyboardInterrupt:
    pass
print(time.monotonic() - start)
"""


def seconds_until_interrupted(sabotage):
    result = subprocess.run(
        args=[sys.executable, "-c", WAIT.format(sabotage=sabotage)],
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
        # A suite started in the background ignores Ctrl-C, and so would the child.
        preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
    )
    return float(result.stdout)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no siginterrupt")
def test_ctrl_c_wakes_a_waiting_main_thread():
    assert seconds_until_interrupted(sabotage="") < 3


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux restarts this wait")
def test_the_test_above_can_fail():
    """What polars does to the handler, done by hand."""
    assert seconds_until_interrupted(sabotage="signal.siginterrupt(signal.SIGINT, False)") > 4

"""run_file_read tells a file that can't be read from everything else that can go wrong."""

from unittest import mock

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.hardcharger.impl import HardchargerAdapter


def read(error: str | None) -> str | None:
    adapter = mock.Mock(spec=HardchargerAdapter, UNREADABLE_FILE=HardchargerAdapter.UNREADABLE_FILE)
    adapter.connections = mock.Mock()
    adapter.connections.execute.side_effect = DbtRuntimeError(msg=error) if error else None
    return HardchargerAdapter.run_file_read(adapter, sql="select 1")


@pytest.mark.parametrize(
    "error",
    [
        "Invalid Input Error: CSV Error on Line: 3",
        "Invalid Input Error: Malformed JSON in file",
        "IO Error: Unexpected end of GZIP stream",
        "IO Error: Input is not a GZIP stream",
        "Not implemented Error: Attempting to open a compressed file, but the compression type is "
        'not supported (compression type "bzip2")',
        "IO Error: No files found that match the pattern",
    ],
)
def test_an_unreadable_file_is_reported(error):
    assert error in (read(error=error) or "")


@pytest.mark.parametrize(
    "error",
    [
        "HTTP Error: HTTP GET error reading 's3://b/a.csv' (HTTP 403 Forbidden)",
        "HTTP Error: 503 Slow Down (execution_error, HTTP 422, request r_1)",
        "IO Error: Connection error for HTTP HEAD to 's3://b/a.csv'",
        "Out of Memory Error: failed to allocate data",
        "Catalog Error: Table with name x does not exist!",
        "INTERRUPT Error: Interrupted!",
    ],
)
def test_any_other_error_is_raised(error):
    with pytest.raises(expected_exception=DbtRuntimeError, match=error.split(":")[0]):
        read(error=error)


def test_no_error():
    assert read(error=None) is None

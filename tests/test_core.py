"""Tests standard tap features using the built-in SDK tests library."""

import datetime
from unittest.mock import patch

import pytest
from hotglue_singer_sdk.testing import get_standard_tap_tests

from tap_navan.streams import _INCREMENTAL_LOOKBACK, TransactionsStream
from tap_navan.tap import TapNavan

SAMPLE_CONFIG = {
    "start_date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d"),
    # TODO: Initialize minimal tap config
    "client_id": "placeholder",
    "client_secret": "placeholder",
}

# _test_stream_connections makes live HTTP calls; excluded by default.
# Replace SAMPLE_CONFIG placeholders with real credentials and call it directly.
_STANDARD_TESTS = [
    t
    for t in get_standard_tap_tests(TapNavan, config=SAMPLE_CONFIG)
    if getattr(t, "__name__", "") != "_test_stream_connections"
]


@pytest.mark.parametrize("test_func", _STANDARD_TESTS)
def test_standard(test_func):
    """Run built-in SDK tap tests (CLI output and catalog discovery)."""
    test_func()


def _transactions_stream(config: dict | None = None) -> TransactionsStream:
    tap = TapNavan(config=config or SAMPLE_CONFIG)
    return TransactionsStream(tap=tap)


def test_replication_start_applies_lookback_to_bookmark():
    """Bookmark path returns bookmark minus the 4-hour incremental lookback."""
    stream = _transactions_stream()
    bookmark = datetime.datetime(2026, 6, 15, 12, 0, 0, tzinfo=datetime.timezone.utc)
    with patch.object(
        stream,
        "get_context_state",
        return_value={"replication_key_value": bookmark.isoformat()},
    ):
        assert stream._replication_start(None) == bookmark - _INCREMENTAL_LOOKBACK


def test_replication_start_start_date_unchanged():
    """Without a bookmark, start_date is returned as-is (no lookback)."""
    start = datetime.datetime(2026, 5, 1, 8, 30, 0, tzinfo=datetime.timezone.utc)
    stream = _transactions_stream(
        {
            "client_id": "placeholder",
            "client_secret": "placeholder",
            "start_date": start.isoformat(),
        }
    )
    with patch.object(stream, "get_context_state", return_value={}):
        assert stream._replication_start(None) == start

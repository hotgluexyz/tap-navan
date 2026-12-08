"""Tests standard tap features using the built-in SDK tests library."""

import datetime
from unittest.mock import patch

import pytest
from dateutil.relativedelta import relativedelta
from hotglue_singer_sdk.testing import get_standard_tap_tests

from tap_navan.streams import TransactionsStream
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


def _patch_now(when: datetime.datetime):
    """Patch streams.datetime.now while keeping fromisoformat/real datetime usable."""
    mock = patch("tap_navan.streams.datetime")
    mocked = mock.start()
    mocked.now.return_value = when
    mocked.fromisoformat = datetime.datetime.fromisoformat
    return mock


def test_date_modified_bounds_full_sync_uses_start_date():
    """Without prior state, date window starts at config start_date."""
    start = datetime.datetime(2026, 5, 1, 8, 30, 0, tzinfo=datetime.timezone.utc)
    stream = _transactions_stream(
        {
            "client_id": "placeholder",
            "client_secret": "placeholder",
            "start_date": start.isoformat(),
        }
    )
    # Empty bookmark placeholder as the SDK creates at sync start.
    stream._tap_state = {"bookmarks": {"transactions": {}}}
    mock = _patch_now(
        datetime.datetime(2026, 6, 15, 12, 0, 0, tzinfo=datetime.timezone.utc)
    )
    try:
        date_from, date_to = stream._date_modified_bounds(None)
    finally:
        mock.stop()

    assert date_from == start.date()
    assert date_to == datetime.date(2026, 6, 15)


def test_date_modified_bounds_with_state_uses_prior_month():
    """With prior non-empty state, window is first of prior month through today."""
    stream = _transactions_stream()
    today = datetime.date(2026, 6, 15)
    stream._tap_state = {
        "bookmarks": {"transactions": {"windowed_resync": True}},
    }
    mock = _patch_now(
        datetime.datetime(2026, 6, 15, 12, 0, 0, tzinfo=datetime.timezone.utc)
    )
    try:
        date_from, date_to = stream._date_modified_bounds(None)
    finally:
        mock.stop()

    assert date_from == today.replace(day=1) - relativedelta(months=1)
    assert date_to == today


def test_date_modified_bounds_clamps_start_date_to_lookback():
    """start_date older than Navan's lookback is clamped on full sync."""
    stream = _transactions_stream(
        {
            "client_id": "placeholder",
            "client_secret": "placeholder",
            "start_date": "2020-01-01T00:00:00+00:00",
        }
    )
    stream._tap_state = {}
    mock = _patch_now(
        datetime.datetime(2026, 6, 15, 12, 0, 0, tzinfo=datetime.timezone.utc)
    )
    try:
        date_from, date_to = stream._date_modified_bounds(None)
    finally:
        mock.stop()

    assert date_from == datetime.date(2026, 4, 15)
    assert date_to == datetime.date(2026, 6, 15)


def test_has_prior_state_cached_across_marker_write():
    """Writing windowed_resync mid-sync must not flip a full sync to windowed."""
    stream = _transactions_stream()
    stream._tap_state = {"bookmarks": {"transactions": {}}}
    assert stream._has_prior_state(None) is False
    stream._mark_windowed_resync(None)
    assert stream.get_context_state(None).get("windowed_resync") is True
    assert stream._has_prior_state(None) is False

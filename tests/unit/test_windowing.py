from datetime import datetime, timezone

import pytest

from observe_ingest.types import Window
from observe_ingest.windowing import advance_watermark, is_watermark_safe


def _utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


def test_advance_watermark_returns_window_end_on_success():
    w = Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))
    assert advance_watermark(before=_utc(2026, 4, 30), window=w, status="success") == _utc(2026, 5, 1)


@pytest.mark.parametrize("status", ["failure", "partial", "running"])
def test_advance_watermark_leaves_watermark_on_non_success(status):
    w = Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))
    assert advance_watermark(before=_utc(2026, 4, 30), window=w, status=status) == _utc(2026, 4, 30)


def test_advance_watermark_before_none_success_returns_end():
    w = Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))
    assert advance_watermark(before=None, window=w, status="success") == _utc(2026, 5, 1)


def test_advance_watermark_before_none_failure_returns_none():
    w = Window(start=_utc(2026, 4, 30), end=_utc(2026, 5, 1))
    assert advance_watermark(before=None, window=w, status="failure") is None


def test_is_watermark_safe_success_moves_forward():
    assert is_watermark_safe(before=_utc(2026, 4, 30), after=_utc(2026, 5, 1), status="success") is True


def test_is_watermark_safe_failure_unchanged():
    assert is_watermark_safe(before=_utc(2026, 4, 30), after=_utc(2026, 4, 30), status="failure") is True


def test_is_watermark_safe_failure_but_moved_is_unsafe():
    assert is_watermark_safe(before=_utc(2026, 4, 30), after=_utc(2026, 5, 1), status="failure") is False


def test_is_watermark_safe_partial_unchanged():
    assert is_watermark_safe(before=_utc(2026, 4, 30), after=_utc(2026, 4, 30), status="partial") is True


def test_is_watermark_safe_success_backward_is_unsafe():
    assert is_watermark_safe(before=_utc(2026, 5, 1), after=_utc(2026, 4, 30), status="success") is False


def test_is_watermark_safe_both_none():
    assert is_watermark_safe(before=None, after=None, status="failure") is True


def test_is_watermark_safe_success_before_none_after_set_is_safe():
    assert is_watermark_safe(before=None, after=_utc(2026, 5, 1), status="success") is True


def test_is_watermark_safe_success_before_none_after_none_is_unsafe():
    assert is_watermark_safe(before=None, after=None, status="success") is False


def test_is_watermark_safe_success_before_set_after_none_is_unsafe():
    assert is_watermark_safe(before=_utc(2026, 4, 30), after=None, status="success") is False

import pytest

from tgdl.filters import MediaFilter, parse_duration, parse_size


def test_parse_duration_examples():
    assert parse_duration("5m") == 300
    assert parse_duration("300") == 300
    assert parse_duration("1h30m") == 5400


def test_parse_size_examples():
    assert parse_size("500MB") == 500 * 1024 * 1024
    assert parse_size("2GB") == 2 * 1024 * 1024 * 1024


def test_parse_duration_rejects_invalid():
    with pytest.raises(ValueError):
        parse_duration("five minutes")


def test_duration_filter_skips_unknown_when_requested():
    filt = MediaFilter(media_type="video", min_duration=300)
    assert filt.matches({"media_kind": "video", "duration_seconds": 299}) is False
    assert filt.matches({"media_kind": "video", "duration_seconds": None}) is False
    assert filt.matches({"media_kind": "video", "duration_seconds": 300}) is True


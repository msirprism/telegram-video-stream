import pytest

from tgdl.streaming_api.range_requests import parse_range_header


def test_parse_range_header_variants():
    assert parse_range_header("bytes=0-9", 100).length == 10
    suffix = parse_range_header("bytes=-10", 100)
    assert (suffix.start, suffix.end, suffix.length) == (90, 99, 10)
    open_end = parse_range_header("bytes=50-", 100)
    assert (open_end.start, open_end.end) == (50, 99)


def test_parse_range_header_invalid():
    with pytest.raises(ValueError):
        parse_range_header("bytes=100-200", 100)


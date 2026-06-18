from __future__ import annotations

import re
from dataclasses import dataclass


_DURATION_RE = re.compile(r"(?P<value>\d+)(?P<unit>[hms])?", re.IGNORECASE)
_SIZE_RE = re.compile(r"^\s*(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>b|kb|mb|gb|tb)?\s*$", re.IGNORECASE)


@dataclass(frozen=True)
class MediaFilter:
    media_type: str = "video"
    min_duration: int | None = None
    max_duration: int | None = None
    min_size: int | None = None
    max_size: int | None = None
    mime: str | None = None
    include_unknown_duration: bool = False

    def matches(self, metadata: dict) -> bool:
        if self.media_type != "all" and metadata.get("media_kind") != self.media_type:
            return False
        duration = metadata.get("duration_seconds")
        if self.min_duration is not None:
            if duration is None:
                return self.include_unknown_duration
            if duration < self.min_duration:
                return False
        if self.max_duration is not None and duration is not None and duration > self.max_duration:
            return False
        size = metadata.get("file_size")
        if self.min_size is not None and (size is None or size < self.min_size):
            return False
        if self.max_size is not None and size is not None and size > self.max_size:
            return False
        if self.mime and metadata.get("mime_type") != self.mime:
            return False
        return True


def parse_duration(value: str | int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, int):
        return value
    text = value.strip()
    if text.isdigit():
        return int(text)
    total = 0
    pos = 0
    for match in _DURATION_RE.finditer(text):
        if match.start() != pos:
            raise ValueError(f"Invalid duration: {value}")
        amount = int(match.group("value"))
        unit = (match.group("unit") or "s").lower()
        total += amount * {"h": 3600, "m": 60, "s": 1}[unit]
        pos = match.end()
    if pos != len(text) or total == 0:
        raise ValueError(f"Invalid duration: {value}")
    return total


def parse_size(value: str | int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, int):
        return value
    match = _SIZE_RE.match(value)
    if not match:
        raise ValueError(f"Invalid size: {value}")
    amount = float(match.group("value"))
    unit = (match.group("unit") or "b").lower()
    multiplier = {"b": 1, "kb": 1024, "mb": 1024**2, "gb": 1024**3, "tb": 1024**4}[unit]
    return int(amount * multiplier)


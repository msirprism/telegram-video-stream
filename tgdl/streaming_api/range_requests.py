from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ByteRange:
    start: int
    end: int
    total: int

    @property
    def length(self) -> int:
        return self.end - self.start + 1

    @property
    def content_range(self) -> str:
        return f"bytes {self.start}-{self.end}/{self.total}"


def parse_range_header(header: str | None, total: int) -> ByteRange | None:
    if not header:
        return None
    if not header.startswith("bytes="):
        raise ValueError("Only bytes ranges are supported")
    spec = header.removeprefix("bytes=").split(",", 1)[0].strip()
    if "-" not in spec:
        raise ValueError("Invalid range")
    start_s, end_s = spec.split("-", 1)
    if start_s == "":
        suffix = int(end_s)
        if suffix <= 0:
            raise ValueError("Invalid suffix range")
        start = max(0, total - suffix)
        end = total - 1
    else:
        start = int(start_s)
        end = int(end_s) if end_s else total - 1
    if start < 0 or end < start or start >= total:
        raise ValueError("Unsatisfiable range")
    return ByteRange(start=start, end=min(end, total - 1), total=total)


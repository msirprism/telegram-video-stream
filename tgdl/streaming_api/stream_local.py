from __future__ import annotations

import mimetypes
from pathlib import Path
from typing import Iterator

from fastapi import HTTPException, Request, Response
from fastapi.responses import StreamingResponse

from .range_requests import ByteRange, parse_range_header


def _iter_file(path: Path, byte_range: ByteRange | None = None, chunk_size: int = 1024 * 1024) -> Iterator[bytes]:
    with path.open("rb") as handle:
        remaining = None
        if byte_range:
            handle.seek(byte_range.start)
            remaining = byte_range.length
        while True:
            size = chunk_size if remaining is None else min(chunk_size, remaining)
            if size <= 0:
                break
            chunk = handle.read(size)
            if not chunk:
                break
            if remaining is not None:
                remaining -= len(chunk)
            yield chunk


def stream_local_file(path: Path, request: Request, media_type: str | None = None) -> Response:
    total = path.stat().st_size
    content_type = media_type or mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    try:
        byte_range = parse_range_header(request.headers.get("range"), total)
    except ValueError:
        raise HTTPException(status_code=416, headers={"Content-Range": f"bytes */{total}"})

    headers = {"Accept-Ranges": "bytes", "Content-Type": content_type}
    if byte_range is None:
        headers["Content-Length"] = str(total)
        status_code = 200
    else:
        headers["Content-Length"] = str(byte_range.length)
        headers["Content-Range"] = byte_range.content_range
        status_code = 206

    if request.method == "HEAD":
        return Response(status_code=status_code, headers=headers, media_type=content_type)
    return StreamingResponse(_iter_file(path, byte_range), status_code=status_code, headers=headers)


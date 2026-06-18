from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from fastapi import HTTPException, Request
from fastapi.responses import StreamingResponse

from .range_requests import parse_range_header


def stream_mtproto_file(
    *,
    client_factory: Callable[[], Any] | None,
    job: dict,
    request: Request,
    request_size: int = 524288,
    semaphore: asyncio.Semaphore | None = None,
) -> StreamingResponse:
    if client_factory is None:
        raise HTTPException(status_code=501, detail="Live MTProto proxy needs Telegram credentials")
    total = job.get("file_size")
    byte_range = None
    offset = 0
    if request.headers.get("range"):
        if total is None:
            raise HTTPException(status_code=416, detail="Cannot satisfy range for unknown file size")
        try:
            byte_range = parse_range_header(request.headers.get("range"), total)
        except ValueError:
            raise HTTPException(status_code=416, headers={"Content-Range": f"bytes */{total}"})
        offset = byte_range.start

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Type": job.get("mime_type") or "application/octet-stream",
    }
    status_code = 200
    if byte_range:
        headers["Content-Range"] = byte_range.content_range
        status_code = 206
        if request.method == "HEAD":
            headers["Content-Length"] = str(byte_range.length)
    elif total is not None and request.method == "HEAD":
        headers["Content-Length"] = str(total)

    if request.method == "HEAD":
        return StreamingResponse(iter(()), status_code=status_code, headers=headers)

    async def body():
        emitted = 0
        if semaphore is None:
            async with client_factory() as client:
                async for chunk in _iter_mtproto_chunks(client, job, offset, request_size, byte_range, emitted):
                    yield chunk
            return
        async with semaphore:
            async with client_factory() as client:
                async for chunk in _iter_mtproto_chunks(client, job, offset, request_size, byte_range, emitted):
                    yield chunk

    return StreamingResponse(body(), status_code=status_code, headers=headers)


async def _iter_mtproto_chunks(client, job, offset, request_size, byte_range, emitted):
    try:
        if not await client.ensure_authorized():
            raise HTTPException(status_code=401, detail="Telegram session is not authorized")
        message = await client.get_message(job["channel_ref"], job["message_id"])
        async for chunk in client.iter_download(message, offset=offset, request_size=request_size):
            if byte_range:
                remaining = byte_range.length - emitted
                if remaining <= 0:
                    break
                chunk = chunk[:remaining]
                emitted += len(chunk)
            yield chunk
    except HTTPException:
        raise
    except Exception:
        return

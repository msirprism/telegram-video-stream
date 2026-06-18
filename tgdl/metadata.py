from __future__ import annotations

import mimetypes
from datetime import datetime
from pathlib import Path
from typing import Any


def _attrs(document: Any) -> list[Any]:
    return list(getattr(document, "attributes", None) or [])


def is_video_attribute(attr: Any) -> bool:
    name = attr.__class__.__name__.lower()
    return name == "documentattributevideo" or name.endswith(".documentattributevideo")


def is_filename_attribute(attr: Any) -> bool:
    return hasattr(attr, "file_name")


def is_video_message(message: Any) -> bool:
    document = getattr(message, "document", None)
    if not document:
        return False
    mime = getattr(document, "mime_type", None) or ""
    return mime.startswith("video/") or any(is_video_attribute(attr) for attr in _attrs(document))


def extract_media_metadata(message: Any, channel_ref: str) -> dict[str, Any] | None:
    document = getattr(message, "document", None)
    if not document:
        return None
    if is_video_message(message):
        kind = "video"
    else:
        mime = getattr(document, "mime_type", "") or ""
        kind = mime.split("/", 1)[0] if "/" in mime else "document"

    duration = width = height = None
    file_name = None
    for attr in _attrs(document):
        if is_video_attribute(attr):
            duration = getattr(attr, "duration", None)
            width = getattr(attr, "w", None)
            height = getattr(attr, "h", None)
        if is_filename_attribute(attr):
            file_name = getattr(attr, "file_name", None)

    mime_type = getattr(document, "mime_type", None)
    ext = Path(file_name).suffix if file_name else (mimetypes.guess_extension(mime_type or "") or ".bin")
    msg_date = getattr(message, "date", None)
    if isinstance(msg_date, datetime):
        date = msg_date.isoformat()
    else:
        date = str(msg_date) if msg_date else None
    caption = getattr(message, "message", None) or getattr(message, "text", None)
    if caption and len(caption) > 4000:
        caption = caption[:4000]

    return {
        "channel_ref": channel_ref,
        "message_id": int(getattr(message, "id")),
        "telegram_media_id": str(getattr(document, "id", "")) or None,
        "media_kind": kind,
        "mime_type": mime_type,
        "file_name": file_name,
        "file_ext": ext,
        "file_size": getattr(document, "size", None),
        "duration_seconds": int(duration) if duration is not None else None,
        "width": width,
        "height": height,
        "date": date,
        "caption": caption,
    }


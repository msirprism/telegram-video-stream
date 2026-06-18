from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path


_SAFE = re.compile(r"[^A-Za-z0-9._-]+")


def sanitize_filename(value: str) -> str:
    cleaned = _SAFE.sub("-", value).strip(".-")
    return cleaned[:160] or "media"


def build_output_path(download_dir: Path, job: dict) -> Path:
    channel = sanitize_filename(job["channel_ref"].lstrip("@") or "channel")
    raw_date = job.get("date")
    try:
        dt = datetime.fromisoformat(raw_date) if raw_date else datetime.utcnow()
    except ValueError:
        dt = datetime.utcnow()
    ext = job.get("file_ext") or ".bin"
    if not ext.startswith("."):
        ext = f".{ext}"
    original = job.get("file_name")
    suffix = f"_{sanitize_filename(Path(original).stem)}" if original else ""
    filename = f"{job['message_id']}_{job['media_kind']}_{dt:%Y-%m-%d_%H%M%S}{suffix}{ext}"
    return download_dir / channel / f"{dt:%Y}" / f"{dt:%m}" / filename


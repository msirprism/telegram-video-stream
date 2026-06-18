from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .filters import MediaFilter
from .metadata import extract_media_metadata
from .queue_store import QueueStore


@dataclass
class ScanSummary:
    scanned: int = 0
    matched: int = 0
    inserted: int = 0
    skipped: int = 0
    last_message_id: int | None = None


async def scan_channel(
    *,
    client: Any,
    store: QueueStore,
    channel_ref: str,
    media_filter: MediaFilter,
    from_id: int | None = None,
    to_id: int | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int | None = None,
    full_rescan: bool = False,
    dry_run: bool = False,
) -> ScanSummary:
    entity = await client.resolve_channel(channel_ref)
    channel = store.get_channel(channel_ref)
    min_id = None if full_rescan else from_id or (channel or {}).get("last_scanned_message_id")
    summary = ScanSummary()

    store.upsert_channel(
        channel_ref,
        title=getattr(entity, "title", None),
        username=getattr(entity, "username", None),
        telegram_id=getattr(entity, "id", None),
        access_hash=str(getattr(entity, "access_hash", "")) or None,
    )

    async for message in client.iter_messages(entity, min_id=min_id, max_id=to_id, limit=limit):
        summary.scanned += 1
        msg_id = int(getattr(message, "id"))
        summary.last_message_id = max(summary.last_message_id or 0, msg_id)
        msg_date = _aware(getattr(message, "date", None))
        if since and msg_date and msg_date < _aware(since):
            summary.skipped += 1
            continue
        if until and msg_date and msg_date > _aware(until):
            summary.skipped += 1
            continue
        metadata = extract_media_metadata(message, channel_ref)
        if not metadata or not media_filter.matches(metadata):
            summary.skipped += 1
            continue
        summary.matched += 1
        if not dry_run and store.upsert_job(metadata):
            summary.inserted += 1

    if not dry_run and summary.last_message_id is not None:
        store.upsert_channel(channel_ref, last_scanned_message_id=summary.last_message_id)
    return summary


def _aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value

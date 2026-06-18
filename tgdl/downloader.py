from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .media_store import ensure_space, paths_for_job
from .queue_store import QueueStore
from .rate_limit import sleep_for_retry


@dataclass
class DownloadSummary:
    completed: int = 0
    failed: int = 0
    skipped: int = 0


async def download_pending(
    *,
    client: Any,
    store: QueueStore,
    download_dir: Path,
    workers: int = 4,
    channel: str | None = None,
    status: str = "pending",
    limit: int | None = None,
    force: bool = False,
    max_retries: int = 5,
) -> DownloadSummary:
    workers = max(1, min(workers, 32))
    store.reset_downloading()
    summary = DownloadSummary()
    lock = asyncio.Lock()
    remaining = {"count": limit}

    async def worker() -> None:
        while True:
            async with lock:
                if remaining["count"] is not None and remaining["count"] <= 0:
                    return
                job = store.claim_next_job(channel=channel, status=status, max_retries=max_retries)
                if not job:
                    return
                if remaining["count"] is not None:
                    remaining["count"] -= 1
            try:
                result = await download_one(client=client, store=store, download_dir=download_dir, job=job, force=force)
            except Exception as exc:  # noqa: BLE001 - persisted for job visibility
                store.mark_failed(job["id"], str(exc))
                async with lock:
                    summary.failed += 1
            else:
                async with lock:
                    if result == "skipped":
                        summary.skipped += 1
                    else:
                        summary.completed += 1

    await asyncio.gather(*(worker() for _ in range(workers)))
    return summary


async def download_one(
    *,
    client: Any,
    store: QueueStore,
    download_dir: Path,
    job: dict,
    force: bool = False,
) -> str:
    final_path, part_path = paths_for_job(download_dir, job)
    if final_path.exists() and not force:
        if _valid_size(final_path, job.get("file_size")):
            store.mark_done(job["id"], final_path)
            return "skipped"
    final_path.parent.mkdir(parents=True, exist_ok=True)
    ensure_space(final_path, job.get("file_size"))
    message = await client.get_message(job["channel_ref"], job["message_id"])
    attempts = 0
    while True:
        try:
            if part_path.exists():
                part_path.unlink()
            await client.download_media(message, part_path)
            if not part_path.exists():
                raise FileNotFoundError(f"download did not create {part_path}")
            if not _valid_size(part_path, job.get("file_size")):
                raise IOError("downloaded size does not match Telegram metadata")
            part_path.replace(final_path)
            store.mark_done(job["id"], final_path)
            return "completed"
        except Exception as exc:  # noqa: BLE001
            attempts += 1
            if attempts >= 3:
                raise
            await sleep_for_retry(attempts, exc)


def _valid_size(path: Path, expected: int | None) -> bool:
    return expected is None or path.stat().st_size == expected


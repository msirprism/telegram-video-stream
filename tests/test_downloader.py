from types import SimpleNamespace

from tgdl.downloader import download_pending
from tgdl.queue_store import QueueStore


class FakeClient:
    async def get_message(self, channel_ref, message_id):
        return SimpleNamespace(id=message_id)

    async def download_media(self, message, part_path):
        part_path.write_bytes(b"abc")


async def test_download_atomic_finalize(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    store.upsert_job(
        {
            "channel_ref": "@example",
            "message_id": 1,
            "telegram_media_id": "doc1",
            "media_kind": "video",
            "mime_type": "video/mp4",
            "file_name": "a.mp4",
            "file_ext": ".mp4",
            "file_size": 3,
            "duration_seconds": 300,
            "width": 1,
            "height": 1,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )

    summary = await download_pending(client=FakeClient(), store=store, download_dir=tmp_path / "downloads")
    done = store.stats()["done"]

    assert summary.completed == 1
    assert done == 1
    assert not list((tmp_path / "downloads").rglob("*.part"))


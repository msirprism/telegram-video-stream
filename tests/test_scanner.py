from datetime import datetime, timezone
from types import SimpleNamespace

from tgdl.filters import MediaFilter
from tgdl.queue_store import QueueStore
from tgdl.scanner import scan_channel


class DocumentAttributeVideo:
    def __init__(self, duration=300):
        self.duration = duration
        self.w = 1280
        self.h = 720


class FakeClient:
    async def resolve_channel(self, ref):
        return SimpleNamespace(id=123, title="Example", username="example", access_hash=456)

    async def iter_messages(self, entity, *, min_id=None, max_id=None, limit=None):
        del entity, min_id, max_id, limit
        for message in [
            _message(1, 299, datetime(2026, 6, 18, tzinfo=timezone.utc)),
            _message(2, 300, datetime(2026, 6, 18, tzinfo=timezone.utc)),
            _message(3, 600, datetime(2026, 6, 1, tzinfo=timezone.utc)),
        ]:
            yield message


def _message(message_id, duration, date):
    return SimpleNamespace(
        id=message_id,
        date=date,
        message=None,
        document=SimpleNamespace(
            id=message_id * 100,
            size=10,
            mime_type="video/mp4",
            attributes=[DocumentAttributeVideo(duration), SimpleNamespace(file_name=f"{message_id}.mp4")],
        ),
    )


async def test_scan_filters_and_persists_jobs(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()

    summary = await scan_channel(
        client=FakeClient(),
        store=store,
        channel_ref="@example",
        media_filter=MediaFilter(media_type="video", min_duration=300),
        since=datetime(2026, 6, 10, tzinfo=timezone.utc),
    )

    jobs = store.list_jobs()
    channel = store.get_channel("@example")

    assert summary.scanned == 3
    assert summary.matched == 1
    assert len(jobs) == 1
    assert jobs[0]["message_id"] == 2
    assert channel["last_scanned_message_id"] == 3


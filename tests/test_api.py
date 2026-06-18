from datetime import datetime, timezone
from types import SimpleNamespace

from fastapi.testclient import TestClient

import tgdl.streaming_api.app as app_module
from tgdl.queue_store import QueueStore
from tgdl.streaming_api.app import create_app


class DocumentAttributeVideo:
    def __init__(self, duration=301, w=640, h=360):
        self.duration = duration
        self.w = w
        self.h = h


def _job(store, path):
    store.upsert_job(
        {
            "channel_ref": "@example",
            "message_id": 1,
            "telegram_media_id": "doc1",
            "media_kind": "video",
            "mime_type": "video/mp4",
            "file_name": "a.mp4",
            "file_ext": ".mp4",
            "file_size": path.stat().st_size,
            "duration_seconds": 300,
            "width": 1,
            "height": 1,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )
    job = store.claim_next_job()
    store.mark_done(job["id"], path)
    return job["id"]


def test_api_media_and_stream_ranges(tmp_path):
    media = tmp_path / "video.mp4"
    media.write_bytes(b"0123456789")
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    job_id = _job(store, media)
    client = TestClient(create_app(store=store))

    listing = client.get("/media")
    assert listing.status_code == 200
    assert listing.json()["items"][0]["stream_url"] == f"/stream/{job_id}"

    full = client.get(f"/stream/{job_id}")
    assert full.status_code == 200
    assert full.headers["accept-ranges"] == "bytes"
    assert full.content == b"0123456789"

    partial = client.get(f"/stream/{job_id}", headers={"Range": "bytes=2-5"})
    assert partial.status_code == 206
    assert partial.headers["content-range"] == "bytes 2-5/10"
    assert partial.content == b"2345"

    invalid = client.get(f"/stream/{job_id}", headers={"Range": "bytes=99-100"})
    assert invalid.status_code == 416


def test_media_browser_page_links_to_stream(tmp_path):
    media = tmp_path / "video.mp4"
    media.write_bytes(b"0123456789")
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    job_id = _job(store, media)
    client = TestClient(create_app(store=store))

    response = client.get("/media", headers={"Accept": "text/html"})

    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert f'href="/watch/{job_id}"' in response.text
    assert f'src="/thumbnail/{job_id}"' in response.text
    assert f'data-hq-id="{job_id}"' in response.text
    assert "Videos TGDL" in response.text
    assert 'action="/scan"' in response.text
    assert 'name="channel"' in response.text
    assert 'list="channel-options"' in response.text


def test_media_browser_page_schedules_hq_generation_when_live(tmp_path, monkeypatch):
    scheduled = []

    def fake_schedule(app, **kwargs):
        del app
        scheduled.append(kwargs)

    monkeypatch.setattr(app_module, "_schedule_frame_thumbnail", fake_schedule)
    monkeypatch.setattr(app_module.shutil, "which", lambda name: "/usr/local/bin/ffmpeg")
    media = tmp_path / "video.mp4"
    media.write_bytes(b"0123456789")
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    job_id = _job(store, media)
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.get("/media", headers={"Accept": "text/html"})

    assert response.status_code == 200
    assert scheduled[0]["job_id"] == job_id
    assert scheduled[0]["at"] == 120


def test_api_bearer_token(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    client = TestClient(create_app(store=store, token="secret"))
    assert client.get("/media").status_code == 401
    assert client.get("/media", headers={"Authorization": "Bearer secret"}).status_code == 200


def test_stream_pending_returns_status_when_live_proxy_disabled(tmp_path):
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
            "file_size": 10,
            "duration_seconds": 300,
            "width": 1,
            "height": 1,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )
    job_id = store.list_jobs()[0]["id"]
    client = TestClient(create_app(store=store))

    response = client.get(f"/stream/{job_id}")

    assert response.status_code == 202
    assert response.json()["detail"]["status"] == "pending"


class FakeProxyClient:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def ensure_authorized(self):
        return True

    async def get_message(self, channel_ref, message_id):
        return {"channel": channel_ref, "message_id": message_id}

    async def resolve_channel(self, ref):
        return SimpleNamespace(id=123, title="Example", username=ref.lstrip("@"), access_hash=456)

    async def list_channels(self, limit=200):
        del limit
        return [
            {"ref": "@example", "title": "Example", "kind": "channel"},
            {"ref": "-100123", "title": "Private Group", "kind": "group"},
        ]

    async def iter_messages(self, entity, *, min_id=None, max_id=None, limit=None):
        del entity, min_id, max_id, limit
        yield SimpleNamespace(
            id=9,
            date=datetime(2026, 6, 18, tzinfo=timezone.utc),
            message="",
            document=SimpleNamespace(
                id=900,
                size=10,
                mime_type="video/mp4",
                attributes=[
                    DocumentAttributeVideo(),
                    SimpleNamespace(file_name="scan.mp4"),
                ],
            ),
        )

    async def iter_download(self, message, *, offset=0, request_size=524288):
        del message, request_size
        payload = b"0123456789"[offset:]
        yield payload

    async def download_media(self, message, path):
        del message
        path.write_bytes(b"0123456789")

    async def download_thumbnail(self, message):
        del message
        return b"jpeg-bytes"


class FailingResolveClient(FakeProxyClient):
    async def resolve_channel(self, ref):
        raise ValueError(f"Cannot find any entity corresponding to {ref}")


def test_stream_live_proxy_when_enabled(tmp_path):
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
            "file_size": 10,
            "duration_seconds": 300,
            "width": 1,
            "height": 1,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )
    job_id = store.list_jobs()[0]["id"]
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.get(f"/stream/{job_id}", headers={"Range": "bytes=2-5"})

    assert response.status_code == 206
    assert response.headers["content-range"] == "bytes 2-5/10"
    assert response.content == b"2345"


def test_watch_page_and_prepare_local_stream_cache(tmp_path):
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
            "file_size": 10,
            "duration_seconds": 300,
            "width": 640,
            "height": 360,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )
    client = TestClient(
        create_app(
            store=store,
            enable_live_proxy=True,
            telegram_client_factory=FakeProxyClient,
            download_dir=tmp_path / "downloads",
        )
    )

    page = client.get("/watch/1")
    response = client.post("/jobs/1/prepare", follow_redirects=False)

    assert page.status_code == 200
    assert "Preparer la lecture" in page.text
    assert response.status_code == 303
    assert response.headers["location"].startswith("/watch/1?")


def test_thumbnail_live_proxy_when_enabled(tmp_path):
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
            "file_size": 10,
            "duration_seconds": 300,
            "width": 1,
            "height": 1,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )
    job_id = store.list_jobs()[0]["id"]
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.get(f"/thumbnail/{job_id}")

    assert response.status_code == 200
    assert response.headers["content-type"] == "image/jpeg"
    assert response.content == b"jpeg-bytes"


def test_thumbnail_caches_telegram_thumbnail(tmp_path):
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
            "file_size": 10,
            "duration_seconds": 300,
            "width": 1,
            "height": 1,
            "date": "2026-06-18T12:00:00+00:00",
            "caption": None,
        }
    )
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.get("/thumbnail/1")
    cached = client.get("/thumbnail/1")

    assert response.status_code == 200
    assert response.content == b"jpeg-bytes"
    assert cached.content == b"jpeg-bytes"


def test_thumbnail_frame_mode_is_explicit_and_cached(tmp_path, monkeypatch):
    async def fake_extract(stream_url, *, at=120, authorization=None):
        assert stream_url.endswith("/stream/1")
        assert at == 120
        assert authorization is None
        return b"frame-jpeg"

    monkeypatch.setattr(app_module, "_extract_video_frame", fake_extract)
    monkeypatch.setattr(app_module.shutil, "which", lambda name: "/usr/local/bin/ffmpeg")
    media = tmp_path / "video.mp4"
    media.write_bytes(b"0123456789")
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    _job(store, media)
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.get("/thumbnail/1?mode=frame&at=120")
    cached_auto = client.get("/thumbnail/1")

    assert response.status_code == 200
    assert response.content == b"frame-jpeg"
    assert cached_auto.content == b"frame-jpeg"


def test_thumbnail_hq_mode_schedules_generation_without_blocking(tmp_path, monkeypatch):
    scheduled = []

    def fake_schedule(app, **kwargs):
        del app
        scheduled.append(kwargs)

    monkeypatch.setattr(app_module, "_schedule_frame_thumbnail", fake_schedule)
    monkeypatch.setattr(app_module.shutil, "which", lambda name: "/usr/local/bin/ffmpeg")
    media = tmp_path / "video.mp4"
    media.write_bytes(b"0123456789")
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    _job(store, media)
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.get("/thumbnail/1?mode=hq&at=120")

    assert response.status_code == 200
    assert response.headers["content-type"] == "image/svg+xml"
    assert scheduled[0]["job_id"] == 1
    assert scheduled[0]["at"] == 120


def test_scan_from_ui_redirects_and_inserts_jobs(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    response = client.post(
        "/scan",
        data={"channel": "@example", "limit": "25", "min_duration": "5m", "type": "video"},
        follow_redirects=False,
    )

    assert response.status_code == 303
    assert response.headers["location"].startswith("/media?")
    assert store.list_jobs(channel="@example")[0]["message_id"] == 9


def test_scan_from_ui_redirects_with_notice_on_resolution_error(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FailingResolveClient)
    )

    response = client.post(
        "/scan",
        data={"channel": "2034177056", "limit": "25", "min_duration": "5m", "type": "video"},
        follow_redirects=False,
    )

    assert response.status_code == 303
    assert "Scan+impossible" in response.headers["location"]
    assert store.list_jobs(channel="2034177056") == []


def test_channels_endpoint_and_datalist(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    client = TestClient(
        create_app(store=store, enable_live_proxy=True, telegram_client_factory=FakeProxyClient)
    )

    channels = client.get("/channels")
    page = client.get("/media", headers={"Accept": "text/html"})

    assert channels.status_code == 200
    assert channels.json()["items"][0]["ref"] == "@example"
    assert '<option value="@example" label="Example · channel"></option>' in page.text
    assert '<option value="-100123" label="Private Group · group"></option>' in page.text

from tgdl.queue_store import QueueStore


def test_queue_store_migrate_upsert_claim_and_stats(tmp_path):
    store = QueueStore(tmp_path / "tgdl.sqlite3")
    store.migrate()
    store.upsert_channel("@example", title="Example")
    inserted = store.upsert_job(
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

    job = store.claim_next_job()

    assert inserted is True
    assert job["status"] == "downloading"
    assert store.stats()["downloading"] == 1


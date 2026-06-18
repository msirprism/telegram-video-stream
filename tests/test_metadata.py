from datetime import datetime, timezone
from types import SimpleNamespace

from tgdl.metadata import extract_media_metadata, is_video_message


class DocumentAttributeVideo:
    def __init__(self, duration=301, w=1920, h=1080):
        self.duration = duration
        self.w = w
        self.h = h


def test_video_detection_by_mime_and_attribute():
    msg = SimpleNamespace(document=SimpleNamespace(mime_type="video/mp4", attributes=[]))
    assert is_video_message(msg) is True

    msg = SimpleNamespace(document=SimpleNamespace(mime_type="application/octet-stream", attributes=[DocumentAttributeVideo()]))
    assert is_video_message(msg) is True


def test_extract_video_metadata():
    filename = SimpleNamespace(file_name="clip.mp4")
    doc = SimpleNamespace(id=99, size=1234, mime_type="video/mp4", attributes=[DocumentAttributeVideo(), filename])
    msg = SimpleNamespace(id=42, document=doc, date=datetime(2026, 6, 18, tzinfo=timezone.utc), message="hello")

    metadata = extract_media_metadata(msg, "@example")

    assert metadata["message_id"] == 42
    assert metadata["media_kind"] == "video"
    assert metadata["duration_seconds"] == 301
    assert metadata["width"] == 1920
    assert metadata["file_name"] == "clip.mp4"


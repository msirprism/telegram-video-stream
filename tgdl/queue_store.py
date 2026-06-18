from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


MIGRATION_DIR = Path(__file__).parent / "migrations"


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def dict_factory(cursor: sqlite3.Cursor, row: tuple[Any, ...]) -> dict[str, Any]:
    return {col[0]: row[idx] for idx, col in enumerate(cursor.description)}


@dataclass
class QueueStore:
    db_path: Path

    def connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = dict_factory
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def migrate(self) -> None:
        with self.connection() as conn:
            for path in sorted(MIGRATION_DIR.glob("*.sql")):
                conn.executescript(path.read_text())

    def upsert_channel(
        self,
        ref: str,
        *,
        title: str | None = None,
        username: str | None = None,
        telegram_id: int | None = None,
        access_hash: str | None = None,
        last_scanned_message_id: int | None = None,
    ) -> None:
        now = utcnow()
        with self.connection() as conn:
            conn.execute(
                """
                INSERT INTO channels (
                  ref, title, username, telegram_id, access_hash,
                  last_scanned_message_id, last_scan_at, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(ref) DO UPDATE SET
                  title=COALESCE(excluded.title, channels.title),
                  username=COALESCE(excluded.username, channels.username),
                  telegram_id=COALESCE(excluded.telegram_id, channels.telegram_id),
                  access_hash=COALESCE(excluded.access_hash, channels.access_hash),
                  last_scanned_message_id=COALESCE(excluded.last_scanned_message_id, channels.last_scanned_message_id),
                  last_scan_at=COALESCE(excluded.last_scan_at, channels.last_scan_at),
                  updated_at=excluded.updated_at
                """,
                (ref, title, username, telegram_id, access_hash, last_scanned_message_id, now, now, now),
            )

    def get_channel(self, ref: str) -> dict[str, Any] | None:
        with self.connection() as conn:
            return conn.execute("SELECT * FROM channels WHERE ref = ?", (ref,)).fetchone()

    def upsert_job(self, metadata: dict[str, Any]) -> bool:
        now = utcnow()
        values = {
            **metadata,
            "status": metadata.get("status") or "pending",
            "created_at": now,
            "updated_at": now,
        }
        columns = [
            "channel_ref",
            "message_id",
            "telegram_media_id",
            "media_kind",
            "mime_type",
            "file_name",
            "file_ext",
            "file_size",
            "duration_seconds",
            "width",
            "height",
            "date",
            "caption",
            "status",
            "created_at",
            "updated_at",
        ]
        with self.connection() as conn:
            before = conn.total_changes
            conn.execute(
                f"""
                INSERT INTO media_jobs ({", ".join(columns)})
                VALUES ({", ".join(":" + col for col in columns)})
                ON CONFLICT(channel_ref, message_id) DO UPDATE SET
                  telegram_media_id=excluded.telegram_media_id,
                  media_kind=excluded.media_kind,
                  mime_type=excluded.mime_type,
                  file_name=excluded.file_name,
                  file_ext=excluded.file_ext,
                  file_size=excluded.file_size,
                  duration_seconds=excluded.duration_seconds,
                  width=excluded.width,
                  height=excluded.height,
                  date=excluded.date,
                  caption=excluded.caption,
                  updated_at=excluded.updated_at
                """,
                values,
            )
            return conn.total_changes > before

    def claim_next_job(
        self,
        *,
        channel: str | None = None,
        status: str = "pending",
        max_retries: int = 5,
    ) -> dict[str, Any] | None:
        now = utcnow()
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            query = """
                SELECT * FROM media_jobs
                WHERE status = ? AND attempts < ?
            """
            params: list[Any] = [status, max_retries]
            if channel:
                query += " AND channel_ref = ?"
                params.append(channel)
            query += " ORDER BY priority DESC, date ASC, id ASC LIMIT 1"
            job = conn.execute(query, params).fetchone()
            if not job:
                return None
            conn.execute(
                "UPDATE media_jobs SET status='downloading', updated_at=? WHERE id=?",
                (now, job["id"]),
            )
            return self.get_job(job["id"], conn=conn)

    def get_job(self, job_id: int, *, conn: sqlite3.Connection | None = None) -> dict[str, Any] | None:
        if conn is not None:
            return conn.execute("SELECT * FROM media_jobs WHERE id = ?", (job_id,)).fetchone()
        with self.connection() as own:
            return own.execute("SELECT * FROM media_jobs WHERE id = ?", (job_id,)).fetchone()

    def list_jobs(
        self,
        *,
        channel: str | None = None,
        media_type: str | None = None,
        min_duration: int | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        query = "SELECT * FROM media_jobs WHERE 1=1"
        params: list[Any] = []
        if channel:
            query += " AND channel_ref = ?"
            params.append(channel)
        if media_type:
            query += " AND media_kind = ?"
            params.append(media_type)
        if min_duration is not None:
            query += " AND duration_seconds >= ?"
            params.append(min_duration)
        if status:
            query += " AND status = ?"
            params.append(status)
        query += " ORDER BY date DESC, id DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        with self.connection() as conn:
            return list(conn.execute(query, params).fetchall())

    def mark_done(self, job_id: int, output_path: Path, *, checksum: str | None = None) -> None:
        now = utcnow()
        with self.connection() as conn:
            conn.execute(
                """
                UPDATE media_jobs
                SET status='done', output_path=?, part_path=NULL, checksum=?, error=NULL,
                    updated_at=?, completed_at=?
                WHERE id=?
                """,
                (str(output_path), checksum, now, now, job_id),
            )
            self.add_event(job_id, "done", f"Completed {output_path}", conn=conn)

    def mark_downloading(self, job_id: int, *, message: str | None = None) -> dict[str, Any] | None:
        now = utcnow()
        with self.connection() as conn:
            conn.execute(
                "UPDATE media_jobs SET status='downloading', error=NULL, updated_at=? WHERE id=?",
                (now, job_id),
            )
            self.add_event(job_id, "downloading", message or "Preparing local stream cache", conn=conn)
            return self.get_job(job_id, conn=conn)

    def mark_failed(self, job_id: int, error: str, *, permanent: bool = False) -> None:
        now = utcnow()
        status = "failed"
        with self.connection() as conn:
            conn.execute(
                """
                UPDATE media_jobs
                SET status=?, attempts=attempts + 1, error=?, updated_at=?
                WHERE id=?
                """,
                (status, f"{'permanent: ' if permanent else ''}{error}", now, job_id),
            )
            self.add_event(job_id, "failed", error, conn=conn)

    def reset_downloading(self) -> int:
        with self.connection() as conn:
            cur = conn.execute("UPDATE media_jobs SET status='pending' WHERE status='downloading'")
            return cur.rowcount

    def retry_failed(self, *, channel: str | None = None, max_attempts: int = 5, force: bool = False) -> int:
        with self.connection() as conn:
            query = "UPDATE media_jobs SET status='pending', error=NULL, updated_at=? WHERE status='failed'"
            params: list[Any] = [utcnow()]
            if not force:
                query += " AND attempts < ? AND (error IS NULL OR error NOT LIKE 'permanent:%')"
                params.append(max_attempts)
            if channel:
                query += " AND channel_ref = ?"
                params.append(channel)
            cur = conn.execute(query, params)
            return cur.rowcount

    def set_priority(self, job_id: int, priority: int) -> dict[str, Any] | None:
        with self.connection() as conn:
            conn.execute(
                "UPDATE media_jobs SET priority=?, updated_at=? WHERE id=?",
                (priority, utcnow(), job_id),
            )
            return self.get_job(job_id, conn=conn)

    def enqueue_download(self, job_id: int, priority: int | None = None) -> dict[str, Any] | None:
        with self.connection() as conn:
            if priority is None:
                conn.execute(
                    "UPDATE media_jobs SET status='pending', updated_at=? WHERE id=?",
                    (utcnow(), job_id),
                )
            else:
                conn.execute(
                    "UPDATE media_jobs SET status='pending', priority=?, updated_at=? WHERE id=?",
                    (priority, utcnow(), job_id),
                )
            return self.get_job(job_id, conn=conn)

    def add_event(
        self,
        job_id: int,
        event_type: str,
        message: str | None = None,
        *,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        target = conn
        if target is None:
            with self.connection() as own:
                self.add_event(job_id, event_type, message, conn=own)
            return
        target.execute(
            "INSERT INTO download_events (job_id, event_type, message, created_at) VALUES (?, ?, ?, ?)",
            (job_id, event_type, message, utcnow()),
        )

    def stats(self) -> dict[str, Any]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS count, COALESCE(SUM(file_size), 0) AS bytes FROM media_jobs GROUP BY status"
            ).fetchall()
            errors = conn.execute(
                """
                SELECT id, channel_ref, message_id, error, updated_at
                FROM media_jobs
                WHERE error IS NOT NULL
                ORDER BY updated_at DESC
                LIMIT 5
                """
            ).fetchall()
        counts = {row["status"]: row["count"] for row in rows}
        return {
            "total": sum(counts.values()),
            "pending": counts.get("pending", 0),
            "downloading": counts.get("downloading", 0),
            "done": counts.get("done", 0),
            "failed": counts.get("failed", 0),
            "total_bytes_downloaded": sum(row["bytes"] for row in rows if row["status"] == "done"),
            "recent_errors": errors,
        }

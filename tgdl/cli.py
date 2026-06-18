from __future__ import annotations

import asyncio
from datetime import datetime, time
from pathlib import Path
from typing import Optional

import typer
import uvicorn

from .config import ensure_directories, load_settings
from .downloader import download_pending
from .filters import MediaFilter, parse_duration, parse_size
from .logging import configure_logging
from .queue_store import QueueStore
from .scanner import scan_channel
from .streaming_api.app import create_app
from .telegram_client import TelegramClientWrapper


app = typer.Typer(help="Scan, download, and locally stream Telegram MTProto media.")


def _store(db_path: Path | None = None) -> QueueStore:
    settings = load_settings(db_path=db_path)
    ensure_directories(settings)
    store = QueueStore(settings.storage.db_path)
    store.migrate()
    return store


def _media_filter(
    media_type: str,
    min_duration: str | None,
    max_duration: str | None,
    min_size: str | None,
    max_size: str | None,
    mime: str | None,
    include_unknown_duration: bool,
) -> MediaFilter:
    return MediaFilter(
        media_type=media_type,
        min_duration=parse_duration(min_duration),
        max_duration=parse_duration(max_duration),
        min_size=parse_size(min_size),
        max_size=parse_size(max_size),
        mime=mime,
        include_unknown_duration=include_unknown_duration,
    )


def _parse_datetime(value: str | None, *, end_of_day: bool = False) -> datetime | None:
    if value is None:
        return None
    text = value.strip()
    if len(text) == 10:
        parsed_date = datetime.fromisoformat(text).date()
        return datetime.combine(parsed_date, time.max if end_of_day else time.min)
    return datetime.fromisoformat(text)


@app.callback()
def main(log_level: str = typer.Option("INFO", "--log-level", help="Logging level.")) -> None:
    configure_logging(log_level)


@app.command()
def auth(
    api_id: Optional[int] = typer.Option(None, "--api-id", help="Telegram API ID."),
    api_hash: Optional[str] = typer.Option(None, "--api-hash", help="Telegram API hash."),
    session: Path = typer.Option(None, "--session", help="Telethon session path."),
    env_file: Path = typer.Option(None, "--env-file", help="Optional .env file."),
) -> None:
    """Authenticate Telegram and create or reuse a local Telethon session."""
    settings = load_settings(api_id=api_id, api_hash=api_hash, session_path=session, env_file=env_file)
    ensure_directories(settings)

    async def run() -> None:
        async with TelegramClientWrapper(settings.telegram) as client:
            existed = await client.ensure_authorized()
            await client.login()
            typer.echo("Existing session is valid." if existed else "Telegram session created.")

    asyncio.run(run())


@app.command()
def scan(
    channel: str = typer.Argument(..., help="Telegram channel username, link, invite, or ID."),
    media_type: str = typer.Option("video", "--type", help="video|photo|document|audio|all"),
    min_duration: Optional[str] = typer.Option(None, "--min-duration", help="Minimum duration, e.g. 5m or 300."),
    max_duration: Optional[str] = typer.Option(None, "--max-duration", help="Maximum duration."),
    min_size: Optional[str] = typer.Option(None, "--min-size", help="Minimum size, e.g. 500MB."),
    max_size: Optional[str] = typer.Option(None, "--max-size", help="Maximum size."),
    mime: Optional[str] = typer.Option(None, "--mime", help="Exact MIME type."),
    include_unknown_duration: bool = typer.Option(False, "--include-unknown-duration", help="Include videos without duration."),
    from_id: Optional[int] = typer.Option(None, "--from-id", help="Only scan messages newer than this ID."),
    to_id: Optional[int] = typer.Option(None, "--to-id", help="Only scan messages up to this ID."),
    since: Optional[str] = typer.Option(None, "--since", help="Reserved for date filtering."),
    until: Optional[str] = typer.Option(None, "--until", help="Reserved for date filtering."),
    limit: Optional[int] = typer.Option(None, "--limit", help="Maximum messages to inspect."),
    full_rescan: bool = typer.Option(False, "--full-rescan", help="Ignore saved incremental scan state."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Print counts without persisting jobs or scan state."),
    db_path: Path = typer.Option(None, "--db-path", help="SQLite database path."),
) -> None:
    """Scan channel history and enqueue matching media jobs."""
    settings = load_settings(db_path=db_path)
    ensure_directories(settings)
    store = QueueStore(settings.storage.db_path)
    store.migrate()
    media_filter = _media_filter(media_type, min_duration, max_duration, min_size, max_size, mime, include_unknown_duration)

    async def run() -> None:
        async with TelegramClientWrapper(settings.telegram) as client:
            summary = await scan_channel(
                client=client,
                store=store,
                channel_ref=channel,
                media_filter=media_filter,
                from_id=from_id,
                to_id=to_id,
                since=_parse_datetime(since),
                until=_parse_datetime(until, end_of_day=True),
                limit=limit,
                full_rescan=full_rescan,
                dry_run=dry_run,
            )
        typer.echo(
            f"scanned={summary.scanned} matched={summary.matched} "
            f"inserted={summary.inserted} skipped={summary.skipped}"
        )

    asyncio.run(run())


@app.command()
def download(
    workers: int = typer.Option(4, "--workers", help="Concurrent download workers, capped at 32."),
    out: Path = typer.Option(None, "--out", help="Download directory."),
    channel: Optional[str] = typer.Option(None, "--channel", help="Limit to a channel ref."),
    status: str = typer.Option("pending", "--status", help="pending|failed"),
    limit: Optional[int] = typer.Option(None, "--limit", help="Maximum jobs to download."),
    force: bool = typer.Option(False, "--force", help="Re-download completed local files."),
    max_retries: int = typer.Option(5, "--max-retries", help="Max persisted attempts before ignoring a job."),
    db_path: Path = typer.Option(None, "--db-path", help="SQLite database path."),
) -> None:
    """Download queued media jobs using bounded async workers."""
    settings = load_settings(db_path=db_path, download_dir=out, workers=workers, max_retries=max_retries)
    ensure_directories(settings)
    store = QueueStore(settings.storage.db_path)
    store.migrate()

    async def run() -> None:
        async with TelegramClientWrapper(settings.telegram) as client:
            summary = await download_pending(
                client=client,
                store=store,
                download_dir=settings.storage.download_dir,
                workers=settings.download.workers,
                channel=channel,
                status=status,
                limit=limit,
                force=force,
                max_retries=settings.download.max_retries,
            )
        typer.echo(f"completed={summary.completed} skipped={summary.skipped} failed={summary.failed}")

    asyncio.run(run())


@app.command()
def sync(
    channel: str = typer.Argument(..., help="Telegram channel username, link, invite, or ID."),
    media_type: str = typer.Option("video", "--type", help="video|photo|document|audio|all"),
    min_duration: Optional[str] = typer.Option(None, "--min-duration", help="Minimum duration, e.g. 5m or 300."),
    max_duration: Optional[str] = typer.Option(None, "--max-duration", help="Maximum duration."),
    min_size: Optional[str] = typer.Option(None, "--min-size", help="Minimum size."),
    max_size: Optional[str] = typer.Option(None, "--max-size", help="Maximum size."),
    mime: Optional[str] = typer.Option(None, "--mime", help="Exact MIME type."),
    include_unknown_duration: bool = typer.Option(False, "--include-unknown-duration", help="Include videos without duration."),
    from_id: Optional[int] = typer.Option(None, "--from-id", help="Only scan messages newer than this ID."),
    to_id: Optional[int] = typer.Option(None, "--to-id", help="Only scan messages up to this ID."),
    since: Optional[str] = typer.Option(None, "--since", help="Only include messages at or after this date/time."),
    until: Optional[str] = typer.Option(None, "--until", help="Only include messages at or before this date/time."),
    workers: int = typer.Option(4, "--workers", help="Concurrent download workers."),
    out: Path = typer.Option(None, "--out", help="Download directory."),
    limit: Optional[int] = typer.Option(None, "--limit", help="Maximum messages to scan."),
    full_rescan: bool = typer.Option(False, "--full-rescan", help="Ignore saved scan state."),
    db_path: Path = typer.Option(None, "--db-path", help="SQLite database path."),
) -> None:
    """Scan and then download matching media in one workflow."""
    settings = load_settings(db_path=db_path, download_dir=out, workers=workers)
    ensure_directories(settings)
    store = QueueStore(settings.storage.db_path)
    store.migrate()
    media_filter = _media_filter(media_type, min_duration, max_duration, min_size, max_size, mime, include_unknown_duration)

    async def run() -> None:
        async with TelegramClientWrapper(settings.telegram) as client:
            scan_summary = await scan_channel(
                client=client,
                store=store,
                channel_ref=channel,
                media_filter=media_filter,
                from_id=from_id,
                to_id=to_id,
                since=_parse_datetime(since),
                until=_parse_datetime(until, end_of_day=True),
                limit=limit,
                full_rescan=full_rescan,
            )
            download_summary = await download_pending(
                client=client,
                store=store,
                download_dir=settings.storage.download_dir,
                workers=settings.download.workers,
                channel=channel,
                max_retries=settings.download.max_retries,
            )
        typer.echo(
            f"scan: scanned={scan_summary.scanned} matched={scan_summary.matched} inserted={scan_summary.inserted}; "
            f"download: completed={download_summary.completed} skipped={download_summary.skipped} failed={download_summary.failed}"
        )

    asyncio.run(run())


@app.command()
def serve(
    host: str = typer.Option("127.0.0.1", "--host", help="Bind host. Defaults to localhost."),
    port: int = typer.Option(8787, "--port", help="Bind port."),
    data_dir: Path = typer.Option(None, "--data-dir", help="Data directory containing tgdl.sqlite3."),
    enable_live_proxy: bool = typer.Option(False, "--enable-live-proxy", help="Allow live Telegram proxy fallback."),
    token: Optional[str] = typer.Option(None, "--token", help="Optional bearer token for API routes."),
    cors_origin: Optional[str] = typer.Option(None, "--cors-origin", help="Optional explicit CORS origin."),
    allow_public_bind: bool = typer.Option(False, "--allow-public-bind", help="Required for 0.0.0.0 binds."),
) -> None:
    """Start the local HTTP API and streaming server."""
    if host == "0.0.0.0" and not allow_public_bind:
        raise typer.BadParameter("Binding to 0.0.0.0 requires --allow-public-bind")
    db_path = data_dir / "tgdl.sqlite3" if data_dir else None
    settings = load_settings(db_path=db_path, host=host, port=port, enable_live_proxy=enable_live_proxy)
    ensure_directories(settings)
    store = QueueStore(settings.storage.db_path)
    store.migrate()
    client_factory = (
        (lambda: TelegramClientWrapper(settings.telegram))
        if settings.telegram.api_id is not None and settings.telegram.api_hash
        else None
    )
    api = create_app(
        store=store,
        token=token,
        cors_origin=cors_origin,
        enable_live_proxy=enable_live_proxy,
        telegram_client_factory=client_factory,
        request_size=settings.download.request_size,
        download_dir=settings.storage.download_dir,
    )
    uvicorn.run(api, host=host, port=port)


@app.command()
def status(db_path: Path = typer.Option(None, "--db-path", help="SQLite database path.")) -> None:
    """Show queue and download status."""
    store = _store(db_path)
    stats = store.stats()
    typer.echo(f"Total jobs: {stats['total']}")
    typer.echo(f"Pending jobs: {stats['pending']}")
    typer.echo(f"Downloading jobs: {stats['downloading']}")
    typer.echo(f"Done jobs: {stats['done']}")
    typer.echo(f"Failed jobs: {stats['failed']}")
    typer.echo(f"Total bytes downloaded: {stats['total_bytes_downloaded']}")
    if stats["recent_errors"]:
        typer.echo("Recent errors:")
        for error in stats["recent_errors"]:
            typer.echo(f"- job={error['id']} {error['channel_ref']}#{error['message_id']}: {error['error']}")


@app.command()
def retry(
    channel: Optional[str] = typer.Option(None, "--channel", help="Limit to channel ref."),
    max_attempts: int = typer.Option(5, "--max-attempts", help="Only reset jobs below this attempt count."),
    force: bool = typer.Option(False, "--force", help="Reset permanent failures too."),
    db_path: Path = typer.Option(None, "--db-path", help="SQLite database path."),
) -> None:
    """Reset retryable failed jobs back to pending."""
    store = _store(db_path)
    count = store.retry_failed(channel=channel, max_attempts=max_attempts, force=force)
    typer.echo(f"reset={count}")


if __name__ == "__main__":
    app()

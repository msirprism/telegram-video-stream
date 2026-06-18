from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from html import escape
from pathlib import Path
import shutil
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from tgdl import __version__
from tgdl.downloader import download_one
from tgdl.filters import MediaFilter, parse_duration
from tgdl.queue_store import QueueStore
from tgdl.scanner import scan_channel

from .schemas import DownloadRequest, PriorityUpdate
from .stream_local import stream_local_file
from .stream_mtproto import stream_mtproto_file


def create_app(
    *,
    store: QueueStore,
    token: str | None = None,
    cors_origin: str | None = None,
    enable_live_proxy: bool = False,
    telegram_client_factory: Callable[[], Any] | None = None,
    request_size: int = 524288,
    download_dir: Path | None = None,
) -> FastAPI:
    app = FastAPI(title="Telegram MTProto Media CLI", version=__version__)
    app.state.store = store
    app.state.enable_live_proxy = enable_live_proxy
    app.state.telegram_client_factory = telegram_client_factory
    app.state.mtproto_semaphore = asyncio.Semaphore(1)
    app.state.hq_thumbnail_semaphore = asyncio.Semaphore(1)
    app.state.thumbnail_tasks = set()
    app.state.prepare_semaphore = asyncio.Semaphore(1)
    app.state.prepare_tasks = set()
    app.state.download_dir = download_dir
    app.state.hq_paused_until = datetime.min.replace(tzinfo=timezone.utc)
    app.state.channels_cache = {"items": [], "expires_at": datetime.min.replace(tzinfo=timezone.utc)}

    if cors_origin:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=[cors_origin],
            allow_methods=["GET", "HEAD", "POST"],
            allow_headers=["Authorization", "Range", "Content-Type"],
        )

    def require_token(authorization: str | None = Header(default=None)) -> None:
        if not token:
            return
        if authorization != f"Bearer {token}":
            raise HTTPException(status_code=401, detail="Missing or invalid bearer token")

    @app.get("/health")
    async def health() -> dict:
        return {"ok": True, "version": __version__}

    @app.get("/media", dependencies=[Depends(require_token)])
    async def list_media(
        request: Request,
        channel: str | None = None,
        type: str | None = None,  # noqa: A002 - API parameter
        min_duration: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        wants_html = _wants_html(request)
        effective_limit = min(limit, 500)
        if wants_html:
            effective_limit = min(limit, 16)
        rows = store.list_jobs(
            channel=channel,
            media_type=type,
            min_duration=parse_duration(min_duration),
            status=status,
            limit=effective_limit,
            offset=offset,
        )
        payload = {"items": [_public_job(row) for row in rows], "limit": effective_limit, "offset": offset}
        if wants_html:
            if enable_live_proxy and telegram_client_factory and shutil.which("ffmpeg"):
                for item in payload["items"]:
                    job_id = int(item["id"])
                    output_path = Path(item["output_path"]) if item.get("output_path") else None
                    if item.get("status") != "done" or not output_path or not output_path.exists():
                        continue
                    cache_path = _frame_thumbnail_cache_path(store.db_path.parent, job_id, 120)
                    if cache_path.exists():
                        continue
                    _schedule_frame_thumbnail(
                        app,
                        job_id=job_id,
                        at=120,
                        stream_url=str(request.url_for("stream", job_id=job_id)),
                        cache_path=cache_path,
                        authorization=request.headers.get("authorization"),
                    )
            return HTMLResponse(
                _media_index_html(
                    payload["items"],
                    limit=effective_limit,
                    offset=offset,
                    notice=request.query_params.get("notice"),
                    channel=channel,
                    min_duration=min_duration,
                    channels=app.state.channels_cache["items"],
                )
            )
        return payload

    @app.get("/channels", dependencies=[Depends(require_token)])
    async def list_channels() -> dict:
        return {"items": await _cached_channels(app, force_refresh=True)}

    @app.get("/thumbnails/status", dependencies=[Depends(require_token)])
    async def thumbnail_status(ids: str, at: int = 120) -> dict:
        ready = []
        for raw_id in ids.split(","):
            try:
                job_id = int(raw_id)
            except ValueError:
                continue
            if _frame_thumbnail_cache_path(store.db_path.parent, job_id, at).exists():
                ready.append(job_id)
        return {"ready": ready}

    @app.post("/scan", dependencies=[Depends(require_token)])
    async def scan_from_ui(request: Request):
        if not telegram_client_factory:
            raise HTTPException(status_code=409, detail="Scan from UI requires Telegram credentials")
        form = parse_qs((await request.body()).decode())
        channel = _form_value(form, "channel").strip()
        if not channel:
            raise HTTPException(status_code=400, detail="Channel is required")
        limit_value = _form_value(form, "limit").strip()
        min_duration = _form_value(form, "min_duration").strip() or "5m"
        media_type = _form_value(form, "type").strip() or "video"
        full_rescan = _form_value(form, "full_rescan") == "on"
        try:
            scan_limit = int(limit_value) if limit_value else 200
            duration_seconds = parse_duration(min_duration)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if scan_limit < 1 or scan_limit > 5000:
            raise HTTPException(status_code=400, detail="Scan limit must be between 1 and 5000")

        async with app.state.mtproto_semaphore:
            async with telegram_client_factory() as client:
                if not await client.ensure_authorized():
                    raise HTTPException(status_code=401, detail="Telegram session is not authorized")
                try:
                    summary = await scan_channel(
                        client=client,
                        store=store,
                        channel_ref=channel,
                        media_filter=MediaFilter(media_type=media_type, min_duration=duration_seconds),
                        limit=scan_limit,
                        full_rescan=full_rescan,
                    )
                except Exception as exc:
                    notice = f"Scan impossible pour {channel}: {exc}"
                else:
                    notice = (
                        f"Scan {channel}: {summary.scanned} messages, "
                        f"{summary.matched} videos, {summary.inserted} insertions, {summary.skipped} ignorees"
                    )
        query = urlencode(
            {
                "channel": channel,
                "type": media_type,
                "min_duration": min_duration,
                "limit": 16,
                "notice": notice,
            }
        )
        return RedirectResponse(f"/media?{query}", status_code=303)

    @app.get("/media/{job_id}", dependencies=[Depends(require_token)])
    async def get_media(job_id: int) -> dict:
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        return _public_job(job)

    @app.get("/watch/{job_id}", dependencies=[Depends(require_token)])
    async def watch(job_id: int, request: Request):
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        is_preparing = job_id in app.state.prepare_tasks or job.get("status") == "downloading"
        can_prepare = bool(telegram_client_factory and download_dir)
        return HTMLResponse(
            _watch_html(
                _public_job(job),
                is_preparing=is_preparing,
                can_prepare=can_prepare,
                notice=request.query_params.get("notice"),
            )
        )

    @app.post("/jobs/{job_id}/prepare", dependencies=[Depends(require_token)])
    async def prepare_stream(job_id: int) -> RedirectResponse:
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        output_path = Path(job["output_path"]) if job.get("output_path") else None
        if job.get("status") == "done" and output_path and output_path.exists():
            return RedirectResponse(f"/watch/{job_id}", status_code=303)
        if not telegram_client_factory or not download_dir:
            raise HTTPException(status_code=409, detail="Preparing stream cache requires Telegram credentials")
        scheduled = _schedule_prepare_download(
            app,
            job_id=job_id,
            store=store,
            download_dir=download_dir,
            client_factory=telegram_client_factory,
        )
        notice = "Preparation deja en cours" if not scheduled else "Preparation de la lecture lancee"
        return RedirectResponse(f"/watch/{job_id}?{urlencode({'notice': notice})}", status_code=303)

    @app.get("/thumbnail/{job_id}", dependencies=[Depends(require_token)])
    async def thumbnail(job_id: int, request: Request, mode: str = "auto", at: int = 120):
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        frame_cache_path = _frame_thumbnail_cache_path(store.db_path.parent, job_id, at)
        output_path = Path(job["output_path"]) if job.get("output_path") else None
        has_local_file = job.get("status") == "done" and output_path and output_path.exists()
        if mode == "frame":
            if frame_cache_path.exists():
                return _jpeg_response(frame_cache_path.read_bytes())
            if not has_local_file or not shutil.which("ffmpeg"):
                return _placeholder_thumbnail(job)
            stream_url = str(request.url_for("stream", job_id=job_id))
            auth_header = request.headers.get("authorization")
            frame = await _extract_video_frame(stream_url, at=at, authorization=auth_header)
            if not frame:
                return _placeholder_thumbnail(job)
            frame_cache_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = frame_cache_path.with_suffix(".tmp")
            tmp_path.write_bytes(frame)
            tmp_path.replace(frame_cache_path)
            return _jpeg_response(frame)

        if mode == "hq":
            if frame_cache_path.exists():
                return _jpeg_response(frame_cache_path.read_bytes())
            cache_path = _telegram_thumbnail_cache_path(store.db_path.parent, job_id)
            if has_local_file and shutil.which("ffmpeg"):
                _schedule_frame_thumbnail(
                    app,
                    job_id=job_id,
                    at=at,
                    stream_url=str(request.url_for("stream", job_id=job_id)),
                    cache_path=frame_cache_path,
                    authorization=request.headers.get("authorization"),
                )
            if cache_path.exists():
                return _jpeg_response(cache_path.read_bytes())
            return _placeholder_thumbnail(job)

        if frame_cache_path.exists():
            return _jpeg_response(frame_cache_path.read_bytes())
        cache_path = _telegram_thumbnail_cache_path(store.db_path.parent, job_id)
        if cache_path.exists():
            return _jpeg_response(cache_path.read_bytes())

        if not telegram_client_factory:
            return _placeholder_thumbnail(job)
        try:
            async with app.state.mtproto_semaphore:
                async with telegram_client_factory() as client:
                    if not await client.ensure_authorized():
                        raise HTTPException(status_code=401, detail="Telegram session is not authorized")
                    message = await client.get_message(job["channel_ref"], job["message_id"])
                    thumbnail_bytes = await client.download_thumbnail(message)
        except HTTPException:
            raise
        except Exception:
            return _placeholder_thumbnail(job)
        if not thumbnail_bytes:
            return _placeholder_thumbnail(job)
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = cache_path.with_suffix(".tmp")
        tmp_path.write_bytes(thumbnail_bytes)
        tmp_path.replace(cache_path)
        return _jpeg_response(thumbnail_bytes)

    @app.api_route("/stream/{job_id}", methods=["GET", "HEAD"], dependencies=[Depends(require_token)])
    async def stream(job_id: int, request: Request):
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        output_path = Path(job["output_path"]) if job.get("output_path") else None
        if job.get("status") == "done" and output_path and output_path.exists():
            return stream_local_file(output_path, request, job.get("mime_type"))
        if _wants_html(request) and not request.headers.get("range"):
            return RedirectResponse(f"/watch/{job_id}", status_code=303)
        if enable_live_proxy:
            return stream_mtproto_file(
                client_factory=telegram_client_factory,
                job=job,
                request=request,
                request_size=request_size,
                semaphore=app.state.mtproto_semaphore,
            )
        raise HTTPException(
            status_code=409 if job.get("status") == "failed" else 202,
            detail={"status": job.get("status"), "message": "File is not available in local cache"},
        )

    @app.post("/jobs/{job_id}/priority", dependencies=[Depends(require_token)])
    async def set_priority(job_id: int, body: PriorityUpdate) -> dict:
        job = store.set_priority(job_id, body.priority)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        return _public_job(job)

    @app.post("/jobs/{job_id}/download", dependencies=[Depends(require_token)])
    async def enqueue_download(job_id: int, body: DownloadRequest | None = None) -> dict:
        job = store.enqueue_download(job_id, None if body is None else body.priority)
        if not job:
            raise HTTPException(status_code=404, detail="Media job not found")
        return _public_job(job)

    return app


def _public_job(job: dict) -> dict:
    return {
        **job,
        "stream_url": f"/stream/{job['id']}",
        "watch_url": f"/watch/{job['id']}",
    }


def _wants_html(request: Request) -> bool:
    accept = request.headers.get("accept", "")
    return "text/html" in accept and "application/json" not in accept


def _media_index_html(
    items: list[dict],
    *,
    limit: int,
    offset: int,
    notice: str | None = None,
    channel: str | None = None,
    min_duration: str | None = None,
    channels: list[dict] | None = None,
) -> str:
    rows = "\n".join(_media_card(item) for item in items)
    if not rows:
        rows = '<p class="empty">Aucune video trouvee pour ces filtres.</p>'
    prev_offset = max(0, offset - limit)
    next_offset = offset + limit
    prev_link = f"/media?limit={limit}&offset={prev_offset}"
    next_link = f"/media?limit={limit}&offset={next_offset}"
    notice_html = f'<div class="notice">{escape(notice)}</div>' if notice else ""
    channel_value = escape(channel or "@saselk")
    min_duration_value = escape(min_duration or "5m")
    channel_options = "\n".join(_channel_option(channel) for channel in channels or [])
    return f"""<!doctype html>
<html lang="fr">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>TGDL Media</title>
  <style>
    :root {{
      color-scheme: light;
      --bg: #f7f7f4;
      --text: #1f2328;
      --muted: #667085;
      --line: #d8d8d2;
      --accent: #0f766e;
      --accent-dark: #115e59;
      --panel: #ffffff;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: var(--bg);
      color: var(--text);
    }}
    header {{
      border-bottom: 1px solid var(--line);
      background: var(--panel);
    }}
    .wrap {{
      width: min(1120px, calc(100vw - 32px));
      margin: 0 auto;
    }}
    .top {{
      display: flex;
      align-items: start;
      justify-content: space-between;
      gap: 16px;
      padding: 24px 0 18px;
    }}
    h1 {{
      margin: 0;
      font-size: 28px;
      line-height: 1.1;
      letter-spacing: 0;
    }}
    .meta {{
      color: var(--muted);
      font-size: 14px;
      margin-top: 8px;
    }}
    .actions {{
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      justify-content: flex-end;
    }}
    .button {{
      display: inline-flex;
      align-items: center;
      height: 36px;
      padding: 0 12px;
      border: 1px solid var(--line);
      border-radius: 6px;
      color: var(--text);
      text-decoration: none;
      background: var(--panel);
      font-size: 14px;
    }}
    .scan {{
      display: grid;
      grid-template-columns: minmax(150px, 1.5fr) minmax(92px, .7fr) minmax(100px, .8fr) auto auto;
      align-items: end;
      gap: 8px;
      padding: 12px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #fbfbf8;
    }}
    .field {{
      display: grid;
      gap: 5px;
      min-width: 0;
    }}
    label {{
      color: var(--muted);
      font-size: 12px;
      font-weight: 700;
    }}
    input, select {{
      width: 100%;
      height: 36px;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 0 10px;
      background: #fff;
      color: var(--text);
      font: inherit;
      font-size: 14px;
    }}
    .check {{
      display: inline-flex;
      align-items: center;
      gap: 6px;
      height: 36px;
      white-space: nowrap;
      color: var(--muted);
      font-size: 13px;
    }}
    .check input {{
      width: 16px;
      height: 16px;
      padding: 0;
    }}
    .submit {{
      height: 36px;
      border: 0;
      border-radius: 6px;
      padding: 0 14px;
      background: var(--accent);
      color: #fff;
      font: inherit;
      font-size: 14px;
      font-weight: 700;
      cursor: pointer;
    }}
    .notice {{
      margin: 14px 0 0;
      padding: 10px 12px;
      border: 1px solid #a7d8ce;
      border-radius: 8px;
      background: #eef8f5;
      color: var(--accent-dark);
      font-size: 14px;
      font-weight: 700;
    }}
    main {{
      padding: 22px 0 36px;
    }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
      gap: 12px;
    }}
    .card {{
      display: grid;
      grid-template-rows: auto 1fr;
      gap: 0;
      min-height: 300px;
      overflow: hidden;
      padding: 0;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--panel);
      text-decoration: none;
      color: inherit;
    }}
    .card a {{
      color: inherit;
      text-decoration: none;
    }}
    .card:hover {{
      border-color: var(--accent);
      box-shadow: 0 8px 22px rgba(15, 118, 110, 0.12);
    }}
    .thumb {{
      position: relative;
      aspect-ratio: 16 / 9;
      background: linear-gradient(135deg, #20252b, #49535d);
      overflow: hidden;
    }}
    .thumb img {{
      width: 100%;
      height: 100%;
      display: block;
      object-fit: cover;
    }}
    .play {{
      position: absolute;
      left: 50%;
      top: 50%;
      width: 48px;
      height: 48px;
      transform: translate(-50%, -50%);
      border-radius: 999px;
      background: rgba(255, 255, 255, 0.92);
      box-shadow: 0 6px 18px rgba(0, 0, 0, 0.22);
    }}
    .play::before {{
      content: "";
      position: absolute;
      left: 19px;
      top: 14px;
      border-left: 16px solid var(--accent-dark);
      border-top: 10px solid transparent;
      border-bottom: 10px solid transparent;
    }}
    .body {{
      display: grid;
      gap: 10px;
      padding: 14px;
    }}
    .title {{
      font-weight: 700;
      overflow-wrap: anywhere;
    }}
    .details {{
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 6px 12px;
      color: var(--muted);
      font-size: 13px;
    }}
    .status {{
      width: fit-content;
      padding: 4px 8px;
      border-radius: 999px;
      background: #e8f3f1;
      color: var(--accent-dark);
      font-size: 12px;
      font-weight: 700;
    }}
    .card-actions {{
      display: flex;
      gap: 8px;
      align-items: center;
      justify-content: space-between;
      margin-top: 2px;
    }}
    .mini-form {{
      margin: 0;
    }}
    .prepare {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      height: 30px;
      border: 1px solid #a7d8ce;
      border-radius: 6px;
      padding: 0 10px;
      background: #eef8f5;
      color: var(--accent-dark);
      font: inherit;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
    }}
    .empty {{
      padding: 24px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--panel);
      color: var(--muted);
    }}
    @media (max-width: 640px) {{
      .top {{ align-items: start; flex-direction: column; }}
      .actions {{ justify-content: flex-start; }}
      .scan {{ grid-template-columns: 1fr; width: 100%; }}
      h1 {{ font-size: 24px; }}
    }}
  </style>
</head>
<body>
  <header>
    <div class="wrap top">
      <div>
        <h1>Videos TGDL</h1>
        <div class="meta">{len(items)} videos affichees · offset {offset} · cliquer une video pour streamer</div>
      </div>
      <nav class="actions" aria-label="Pagination">
        <a class="button" href="{prev_link}">Precedent</a>
        <a class="button" href="{next_link}">Suivant</a>
        <a class="button" href="/docs">API docs</a>
      </nav>
    </div>
    <div class="wrap">
      <form class="scan" method="post" action="/scan">
        <div class="field">
          <label for="channel">Channel</label>
          <input id="channel" name="channel" value="{channel_value}" placeholder="@channel" list="channel-options" autocomplete="off" required>
          <datalist id="channel-options">
            {channel_options}
          </datalist>
        </div>
        <div class="field">
          <label for="limit">Scan limit</label>
          <input id="limit" name="limit" type="number" min="1" max="5000" value="200">
        </div>
        <div class="field">
          <label for="min_duration">Min duration</label>
          <input id="min_duration" name="min_duration" value="{min_duration_value}" placeholder="5m">
        </div>
        <input type="hidden" name="type" value="video">
        <label class="check"><input name="full_rescan" type="checkbox"> Full rescan</label>
        <button class="submit" type="submit">Scan</button>
      </form>
      {notice_html}
    </div>
  </header>
  <main class="wrap">
    <section class="grid" aria-label="Videos">
      {rows}
    </section>
  </main>
  <script>
    async function loadChannels() {{
      const list = document.getElementById("channel-options");
      if (!list || list.dataset.loaded === "1") return;
      try {{
        const response = await fetch("/channels", {{ headers: {{ "Accept": "application/json" }} }});
        if (!response.ok) return;
        const payload = await response.json();
        list.replaceChildren(...payload.items.map((channel) => {{
          const option = document.createElement("option");
          option.value = channel.ref || "";
          option.label = `${{channel.title || channel.ref}} · ${{channel.kind || "channel"}}`;
          return option;
        }}));
        list.dataset.loaded = "1";
      }} catch (_err) {{}}
    }}
    async function refreshHqThumbnails() {{
      const images = [...document.querySelectorAll("img[data-hq-id]")];
      const ids = images.map((img) => img.dataset.hqId).filter(Boolean);
      if (!ids.length) return true;
      try {{
        const response = await fetch(`/thumbnails/status?ids=${{ids.join(",")}}&at=120`, {{ headers: {{ "Accept": "application/json" }} }});
        if (!response.ok) return false;
        const payload = await response.json();
        const ready = new Set(payload.ready.map(String));
        for (const img of images) {{
          if (!ready.has(img.dataset.hqId)) continue;
          img.src = `/thumbnail/${{img.dataset.hqId}}?mode=hq&at=120&v=${{Date.now()}}`;
          delete img.dataset.hqId;
        }}
        return document.querySelectorAll("img[data-hq-id]").length === 0;
      }} catch (_err) {{
        return false;
      }}
    }}
    window.addEventListener("load", loadChannels, {{ once: true }});
    window.addEventListener("load", () => {{
      let attempts = 0;
      const timer = window.setInterval(async () => {{
        attempts += 1;
        const done = await refreshHqThumbnails();
        if (done || attempts >= 60) window.clearInterval(timer);
      }}, 5000);
    }}, {{ once: true }});
    document.getElementById("channel")?.addEventListener("focus", loadChannels);
  </script>
</body>
</html>"""


def _media_card(item: dict) -> str:
    title = item.get("file_name") or f"Message {item.get('message_id')}"
    duration = _format_duration(item.get("duration_seconds"))
    size = _format_size(item.get("file_size"))
    resolution = _format_resolution(item.get("width"), item.get("height"))
    date = escape(str(item.get("date") or "date inconnue"))
    status = escape(str(item.get("status") or "unknown"))
    watch_url = escape(item["watch_url"])
    job_id = escape(str(item["id"]))
    thumb_url = f"/thumbnail/{job_id}"
    if item.get("status") == "done":
        action_html = f'<a class="prepare" href="{watch_url}">Lire</a>'
    elif item.get("status") == "downloading":
        action_html = f'<a class="prepare" href="{watch_url}">Suivre</a>'
    else:
        action_html = f"""<form class="mini-form" method="post" action="/jobs/{job_id}/prepare">
        <button class="prepare" type="submit">Preparer</button>
      </form>"""
    return f"""<article class="card">
  <a class="thumb" href="{watch_url}" aria-label="Ouvrir {escape(str(title))}">
    <img src="{thumb_url}" alt="" loading="lazy" decoding="async" data-hq-id="{job_id}">
    <span class="play" aria-hidden="true"></span>
  </a>
  <div class="body">
    <div>
      <a class="title" href="{watch_url}">{escape(str(title))}</a>
      <div class="meta">{escape(str(item.get("channel_ref") or ""))} · message {escape(str(item.get("message_id") or ""))}</div>
    </div>
    <div class="details">
      <span>Duree</span><strong>{duration}</strong>
      <span>Taille</span><strong>{size}</strong>
      <span>Resolution</span><strong>{resolution}</strong>
      <span>Date</span><strong>{date}</strong>
    </div>
    <div class="card-actions">
      <span class="status">{status}</span>
      {action_html}
    </div>
  </div>
</article>"""


def _watch_html(
    job: dict,
    *,
    is_preparing: bool,
    can_prepare: bool,
    notice: str | None = None,
) -> str:
    title = escape(str(job.get("file_name") or f"Message {job.get('message_id')}"))
    status = escape(str(job.get("status") or "unknown"))
    channel = escape(str(job.get("channel_ref") or ""))
    message_id = escape(str(job.get("message_id") or ""))
    duration = _format_duration(job.get("duration_seconds"))
    size = _format_size(job.get("file_size"))
    resolution = _format_resolution(job.get("width"), job.get("height"))
    job_id = escape(str(job["id"]))
    stream_url = escape(job["stream_url"])
    thumb_url = f"/thumbnail/{job_id}?mode=hq&at=120"
    notice_html = f'<div class="notice">{escape(notice)}</div>' if notice else ""
    if job.get("status") == "done":
        player = f"""
      <video class="player" controls preload="metadata" poster="{thumb_url}">
        <source src="{stream_url}" type="{escape(str(job.get("mime_type") or "video/mp4"))}">
      </video>"""
        state = "Pret pour streaming local"
        refresh = ""
    elif is_preparing:
        player = f"""
      <div class="pending">
        <img src="{thumb_url}" alt="" loading="eager" decoding="async">
        <div>
          <h2>Preparation en cours</h2>
          <p>Le fichier est mis en cache local pour permettre une lecture stable avec les requetes Range du navigateur.</p>
        </div>
      </div>"""
        state = "Preparation en cours"
        refresh = _watch_refresh_script(int(job["id"]))
    elif can_prepare:
        player = f"""
      <div class="pending">
        <img src="{thumb_url}" alt="" loading="eager" decoding="async">
        <div>
          <h2>Lecture locale recommandee</h2>
          <p>Le proxy Telegram live est fragile pour un lecteur video. Prepare ce fichier pour le streamer depuis le disque local.</p>
          <form method="post" action="/jobs/{job_id}/prepare">
            <button class="primary" type="submit">Preparer la lecture</button>
          </form>
        </div>
      </div>"""
        state = "En attente de preparation"
        refresh = ""
    else:
        player = f"""
      <div class="pending">
        <img src="{thumb_url}" alt="" loading="eager" decoding="async">
        <div>
          <h2>Fichier non disponible localement</h2>
          <p>Demarre le serveur avec les identifiants Telegram pour preparer ce media, ou lance le downloader CLI.</p>
        </div>
      </div>"""
        state = "Non disponible"
        refresh = ""
    return f"""<!doctype html>
<html lang="fr">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{title}</title>
  <style>
    :root {{
      color-scheme: light;
      --bg: #f7f7f4;
      --text: #1f2328;
      --muted: #667085;
      --line: #d8d8d2;
      --accent: #0f766e;
      --accent-dark: #115e59;
      --panel: #ffffff;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: var(--bg);
      color: var(--text);
    }}
    .wrap {{
      width: min(1040px, calc(100vw - 32px));
      margin: 0 auto;
    }}
    header {{
      border-bottom: 1px solid var(--line);
      background: var(--panel);
    }}
    .top {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 18px 0;
    }}
    a {{
      color: inherit;
      text-decoration: none;
    }}
    .button, .primary {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      height: 36px;
      border-radius: 6px;
      padding: 0 12px;
      font: inherit;
      font-size: 14px;
      font-weight: 700;
      cursor: pointer;
    }}
    .button {{
      border: 1px solid var(--line);
      background: var(--panel);
    }}
    .primary {{
      border: 0;
      background: var(--accent);
      color: #fff;
    }}
    main {{
      padding: 22px 0 36px;
      display: grid;
      gap: 16px;
    }}
    h1 {{
      margin: 0;
      font-size: 24px;
      line-height: 1.15;
      letter-spacing: 0;
      overflow-wrap: anywhere;
    }}
    h2 {{
      margin: 0 0 8px;
      font-size: 20px;
      letter-spacing: 0;
    }}
    p {{
      margin: 0 0 14px;
      color: var(--muted);
      line-height: 1.45;
    }}
    .meta {{
      margin-top: 8px;
      color: var(--muted);
      font-size: 14px;
    }}
    .notice {{
      padding: 10px 12px;
      border: 1px solid #a7d8ce;
      border-radius: 8px;
      background: #eef8f5;
      color: var(--accent-dark);
      font-size: 14px;
      font-weight: 700;
    }}
    .player {{
      width: 100%;
      max-height: calc(100vh - 220px);
      aspect-ratio: 16 / 9;
      background: #111;
      border: 1px solid var(--line);
      border-radius: 8px;
      display: block;
    }}
    .pending {{
      display: grid;
      grid-template-columns: minmax(280px, 1.2fr) 1fr;
      gap: 18px;
      align-items: center;
      padding: 16px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--panel);
    }}
    .pending img {{
      width: 100%;
      aspect-ratio: 16 / 9;
      object-fit: cover;
      border-radius: 6px;
      background: #20252b;
    }}
    .facts {{
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 8px;
    }}
    .fact {{
      padding: 10px 12px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--panel);
      min-width: 0;
    }}
    .fact span {{
      display: block;
      color: var(--muted);
      font-size: 12px;
      font-weight: 700;
    }}
    .fact strong {{
      display: block;
      margin-top: 4px;
      overflow-wrap: anywhere;
      font-size: 14px;
    }}
    @media (max-width: 720px) {{
      .top {{ align-items: start; flex-direction: column; }}
      .pending {{ grid-template-columns: 1fr; }}
      .facts {{ grid-template-columns: 1fr 1fr; }}
      h1 {{ font-size: 22px; }}
    }}
  </style>
</head>
<body>
  <header>
    <div class="wrap top">
      <div>
        <h1>{title}</h1>
        <div class="meta">{channel} · message {message_id} · {state}</div>
      </div>
      <a class="button" href="/media">Retour</a>
    </div>
  </header>
  <main class="wrap">
    {notice_html}
    {player}
    <section class="facts" aria-label="Details media">
      <div class="fact"><span>Status</span><strong>{status}</strong></div>
      <div class="fact"><span>Duree</span><strong>{duration}</strong></div>
      <div class="fact"><span>Taille</span><strong>{size}</strong></div>
      <div class="fact"><span>Resolution</span><strong>{resolution}</strong></div>
    </section>
  </main>
  {refresh}
</body>
</html>"""


def _watch_refresh_script(job_id: int) -> str:
    return f"""<script>
    const timer = window.setInterval(async () => {{
      try {{
        const response = await fetch("/media/{job_id}", {{ headers: {{ "Accept": "application/json" }} }});
        if (!response.ok) return;
        const payload = await response.json();
        if (payload.status === "done") {{
          window.clearInterval(timer);
          window.location.reload();
        }}
      }} catch (_err) {{}}
    }}, 3000);
  </script>"""


def _channel_option(channel: dict) -> str:
    ref = escape(str(channel.get("ref") or ""))
    title = escape(str(channel.get("title") or ref))
    kind = escape(str(channel.get("kind") or "channel"))
    return f'<option value="{ref}" label="{title} · {kind}"></option>'


def _schedule_frame_thumbnail(
    app: FastAPI,
    *,
    job_id: int,
    at: int,
    stream_url: str,
    cache_path: Path,
    authorization: str | None = None,
) -> None:
    key = (job_id, max(0, min(at, 24 * 3600)))
    now = datetime.now(timezone.utc)
    if app.state.hq_paused_until > now:
        return
    if key in app.state.thumbnail_tasks:
        return
    app.state.thumbnail_tasks.add(key)

    async def run() -> None:
        try:
            if app.state.hq_paused_until > datetime.now(timezone.utc):
                return
            async with app.state.hq_thumbnail_semaphore:
                if app.state.hq_paused_until > datetime.now(timezone.utc):
                    return
                if cache_path.exists():
                    return
                frame = await _extract_video_frame(stream_url, at=at, authorization=authorization)
                if not frame:
                    app.state.hq_paused_until = datetime.now(timezone.utc) + timedelta(minutes=30)
                    return
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = cache_path.with_suffix(".tmp")
                tmp_path.write_bytes(frame)
                tmp_path.replace(cache_path)
        finally:
            app.state.thumbnail_tasks.discard(key)

    asyncio.create_task(run())


def _schedule_prepare_download(
    app: FastAPI,
    *,
    job_id: int,
    store: QueueStore,
    download_dir: Path,
    client_factory: Callable[[], Any],
) -> bool:
    if job_id in app.state.prepare_tasks:
        return False
    app.state.prepare_tasks.add(job_id)

    async def run() -> None:
        try:
            job = store.get_job(job_id)
            if not job:
                return
            output_path = Path(job["output_path"]) if job.get("output_path") else None
            if job.get("status") == "done" and output_path and output_path.exists():
                return
            job = store.mark_downloading(job_id, message="Preparing local stream cache")
            if not job:
                return
            async with app.state.prepare_semaphore:
                async with app.state.mtproto_semaphore:
                    async with client_factory() as client:
                        if not await client.ensure_authorized():
                            store.mark_failed(job_id, "Telegram session is not authorized")
                            return
                        await download_one(client=client, store=store, download_dir=download_dir, job=job)
        except Exception as exc:  # noqa: BLE001 - keep the failure visible in the UI
            store.mark_failed(job_id, str(exc))
        finally:
            app.state.prepare_tasks.discard(job_id)

    asyncio.create_task(run())
    return True


async def _cached_channels(app: FastAPI, *, force_refresh: bool = False) -> list[dict]:
    cache = app.state.channels_cache
    now = datetime.now(timezone.utc)
    if not force_refresh and cache["expires_at"] > now:
        return cache["items"]
    client_factory = app.state.telegram_client_factory
    if not client_factory:
        return []
    try:
        async with app.state.mtproto_semaphore:
            async with client_factory() as client:
                if not await client.ensure_authorized():
                    return []
                items = await client.list_channels()
    except Exception:
        return cache["items"]
    cache["items"] = items
    cache["expires_at"] = now + timedelta(minutes=10)
    return items


def _format_duration(seconds: int | None) -> str:
    if seconds is None:
        return "inconnue"
    hours, rem = divmod(int(seconds), 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}h {minutes:02d}m"
    return f"{minutes}m {secs:02d}s"


def _format_size(size: int | None) -> str:
    if size is None:
        return "inconnue"
    value = float(size)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024
    return f"{value:.1f} GB"


def _format_resolution(width: int | None, height: int | None) -> str:
    if not width or not height:
        return "inconnue"
    return f"{width}x{height}"


def _form_value(form: dict[str, list[str]], key: str) -> str:
    values = form.get(key)
    return values[0] if values else ""


def _telegram_thumbnail_cache_path(data_dir: Path, job_id: int) -> Path:
    return data_dir / "thumbnails" / f"{job_id}_telegram.jpg"


def _frame_thumbnail_cache_path(data_dir: Path, job_id: int, at: int) -> Path:
    safe_at = max(0, min(at, 24 * 3600))
    return data_dir / "thumbnails" / f"{job_id}_{safe_at}.jpg"


def _jpeg_response(content: bytes) -> Response:
    return Response(
        content,
        media_type="image/jpeg",
        headers={"Cache-Control": "private, max-age=86400"},
    )


def _placeholder_thumbnail(job: dict) -> Response:
    title = escape(str(job.get("file_name") or f"Video {job.get('id')}"))
    duration = escape(_format_duration(job.get("duration_seconds")))
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="640" height="360" viewBox="0 0 640 360">
  <defs>
    <linearGradient id="bg" x1="0" x2="1" y1="0" y2="1">
      <stop offset="0" stop-color="#263238"/>
      <stop offset="1" stop-color="#0f766e"/>
    </linearGradient>
  </defs>
  <rect width="640" height="360" fill="url(#bg)"/>
  <circle cx="320" cy="180" r="48" fill="rgba(255,255,255,.9)"/>
  <path d="M307 151 L307 209 L356 180 Z" fill="#115e59"/>
  <text x="32" y="306" fill="white" font-family="Arial, sans-serif" font-size="28" font-weight="700">{title}</text>
  <text x="32" y="336" fill="rgba(255,255,255,.82)" font-family="Arial, sans-serif" font-size="20">{duration}</text>
</svg>"""
    return Response(
        svg,
        media_type="image/svg+xml",
        headers={"Cache-Control": "private, max-age=3600"},
    )


async def _extract_video_frame(
    stream_url: str,
    *,
    at: int = 120,
    authorization: str | None = None,
) -> bytes | None:
    command = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
    ]
    if authorization:
        command.extend(["-headers", f"Authorization: {authorization}\r\n"])
    command.extend(
        [
            "-ss",
            str(max(0, at)),
            "-i",
            stream_url,
            "-frames:v",
            "1",
            "-vf",
            "scale='min(640,iw)':-2",
            "-f",
            "image2pipe",
            "-vcodec",
            "mjpeg",
            "pipe:1",
        ]
    )
    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _stderr = await asyncio.wait_for(process.communicate(), timeout=45)
    except (OSError, TimeoutError, asyncio.TimeoutError):
        return None
    if process.returncode != 0 or not stdout:
        return None
    return stdout

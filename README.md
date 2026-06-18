# Telegram MTProto Media CLI

`tgdl` is a local-first command-line tool for scanning Telegram channels you can already access, filtering media metadata, downloading selected files, and streaming completed downloads through a localhost HTTP API.

The default workflow is designed for long-form videos, but the scanner also supports photos, documents, audio files, MIME filters, size filters, date ranges, and incremental rescans.

## Features

- Authenticate with Telegram through Telethon and store a reusable local session.
- Scan accessible channels without downloading file bodies.
- Filter media by type, duration, file size, MIME type, message ID, and date range.
- Persist scan results and download state in SQLite.
- Download queued media with bounded concurrent workers and retry support.
- Serve a local FastAPI media browser and JSON API with byte-range streaming.
- Protect API routes with an optional bearer token.
- Keep the HTTP server bound to `127.0.0.1` by default.

## Requirements

- Python 3.12 or newer.
- A Telegram API ID and API hash from Telegram.
- Access, from your Telegram account, to the channels you want to scan.
- Optional: `ffmpeg` for generated video frame thumbnails in the local web UI.

## Install

Clone the repository and install it in editable mode:

```bash
git clone <your-repo-url>
cd telegram-mtproto-media-cli-prd
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
```

Check that the CLI is available:

```bash
tgdl --help
```

## Configuration

`tgdl` can read configuration from CLI flags, environment variables, or `~/.tgdl/config.toml`.

Configuration precedence:

```text
CLI flags > environment variables > config.toml > defaults
```

The quickest local setup is to copy the example environment file:

```bash
cp .env.example .env
```

Then fill in your Telegram credentials:

```dotenv
TGDL_API_ID=123456
TGDL_API_HASH=your-api-hash
TGDL_SESSION_PATH=./data/tgdl.session
TGDL_DB_PATH=./data/tgdl.sqlite3
TGDL_DOWNLOAD_DIR=./data/downloads
```

You can also use `~/.tgdl/config.toml`:

```toml
[telegram]
api_id = 123456
api_hash = "your-api-hash"
session_path = "~/.tgdl/tgdl.session"

[storage]
db_path = "~/.tgdl/tgdl.sqlite3"
download_dir = "~/.tgdl/downloads"

[download]
workers = 4
max_retries = 5
request_size = 524288

[server]
host = "127.0.0.1"
port = 8787
enable_live_proxy = false
```

Supported environment variables:

- `TGDL_API_ID`
- `TGDL_API_HASH`
- `TGDL_SESSION_PATH`
- `TGDL_DB_PATH`
- `TGDL_DOWNLOAD_DIR`
- `TGDL_WORKERS`
- `TGDL_MAX_RETRIES`
- `TGDL_SERVER_HOST`
- `TGDL_SERVER_PORT`

## Quick Start

Authenticate and create a local Telethon session:

```bash
tgdl auth
```

Scan a channel for videos longer than five minutes:

```bash
tgdl scan @example_channel --type video --min-duration 5m
```

Download pending jobs:

```bash
tgdl download --workers 4
```

Start the local media API and browser:

```bash
tgdl serve --host 127.0.0.1 --port 8787
```

Open:

```text
http://127.0.0.1:8787/media
```

## CLI Usage

Authenticate:

```bash
tgdl auth --session ./data/tgdl.session
```

Scan without downloading file bodies:

```bash
tgdl scan @example_channel \
  --type video \
  --min-duration 5m \
  --max-size 2GB \
  --since 2026-01-01 \
  --limit 500
```

Run a scan without saving jobs:

```bash
tgdl scan @example_channel --type video --min-duration 5m --dry-run
```

Download queued jobs:

```bash
tgdl download --workers 8 --out ./data/downloads
```

Scan and download in one command:

```bash
tgdl sync @example_channel --type video --min-duration 300 --workers 8
```

Inspect queue health:

```bash
tgdl status
```

Reset retryable failed jobs back to pending:

```bash
tgdl retry --max-attempts 5
```

Serve the API with a bearer token:

```bash
tgdl serve --token "change-me"
```

Use the token in requests:

```bash
curl -H "Authorization: Bearer change-me" http://127.0.0.1:8787/media
```

## Filters

Common scan filters:

- `--type`: `video`, `photo`, `document`, `audio`, or `all`.
- `--min-duration` / `--max-duration`: seconds or shorthand values such as `5m`.
- `--min-size` / `--max-size`: values such as `500MB`, `2GB`, or raw bytes.
- `--mime`: exact MIME type.
- `--include-unknown-duration`: include videos where Telegram does not expose duration metadata.
- `--from-id` / `--to-id`: message ID bounds.
- `--since` / `--until`: ISO date or datetime values.
- `--full-rescan`: ignore saved incremental scan state.

## HTTP API

`tgdl serve` exposes both JSON endpoints and simple HTML pages.

Core endpoints:

- `GET /health`
- `GET /media`
- `GET /media/{job_id}`
- `GET /watch/{job_id}`
- `GET /stream/{job_id}`
- `GET /channels`
- `POST /scan`
- `POST /jobs/{job_id}/prepare`
- `POST /jobs/{job_id}/priority`
- `POST /jobs/{job_id}/download`

`/stream/{job_id}` supports `Range` requests and returns `206 Partial Content` for valid byte ranges.

By default, only files that have already been downloaded are streamable. Use `--enable-live-proxy` if you want the server to proxy missing files from Telegram on demand.

## Security and Responsible Use

- This project does not bypass Telegram access controls. It can only scan channels available to the authenticated Telegram account.
- You are responsible for respecting channel rules, copyright, Telegram terms, and applicable law.
- Keep `.env`, Telethon session files, and downloaded media out of git.
- The API binds to `127.0.0.1` by default.
- Binding to `0.0.0.0` requires `--allow-public-bind`.
- Use `--token` when exposing the API beyond your own machine.
- Wildcard CORS is not enabled by default.
- Logs redact common secret patterns such as API hashes, auth codes, bearer tokens, phone-like values, and session strings.

## Development

Install development dependencies:

```bash
python -m pip install -e ".[dev]"
```

Run tests:

```bash
pytest
```

Run the CLI from the working tree:

```bash
tgdl --help
```

Manual end-to-end testing requires valid Telegram credentials and a channel that the authenticated account can access.

## Project Layout

```text
tgdl/
  cli.py                  Typer CLI commands
  config.py               Settings and environment loading
  scanner.py              Telegram channel scanning
  downloader.py           Download workers
  queue_store.py          SQLite queue and scan state
  streaming_api/          FastAPI app and streaming helpers
tests/                    Unit and API tests
pyproject.toml            Package metadata and dependencies
.env.example              Local configuration template
```

## License

The package metadata declares this project as MIT licensed. Add a `LICENSE` file before publishing if you want GitHub and package indexes to display the full license text automatically.

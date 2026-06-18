from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


DEFAULT_DATA_DIR = Path.home() / ".tgdl"


@dataclass(frozen=True)
class TelegramConfig:
    api_id: int | None = None
    api_hash: str | None = None
    session_path: Path = DEFAULT_DATA_DIR / "tgdl.session"


@dataclass(frozen=True)
class StorageConfig:
    db_path: Path = DEFAULT_DATA_DIR / "tgdl.sqlite3"
    download_dir: Path = DEFAULT_DATA_DIR / "downloads"


@dataclass(frozen=True)
class DownloadConfig:
    workers: int = 4
    max_retries: int = 5
    request_size: int = 524288


@dataclass(frozen=True)
class ServerConfig:
    host: str = "127.0.0.1"
    port: int = 8787
    enable_live_proxy: bool = False


@dataclass(frozen=True)
class Settings:
    telegram: TelegramConfig = TelegramConfig()
    storage: StorageConfig = StorageConfig()
    download: DownloadConfig = DownloadConfig()
    server: ServerConfig = ServerConfig()


def _expand(value: str | Path) -> Path:
    return Path(value).expanduser()


def _read_toml(path: Path | None) -> dict[str, Any]:
    if path is None or not path.exists():
        return {}
    with path.open("rb") as handle:
        return tomllib.load(handle)


def load_settings(
    *,
    env_file: Path | None = None,
    config_path: Path | None = None,
    api_id: int | None = None,
    api_hash: str | None = None,
    session_path: Path | None = None,
    db_path: Path | None = None,
    download_dir: Path | None = None,
    workers: int | None = None,
    max_retries: int | None = None,
    host: str | None = None,
    port: int | None = None,
    enable_live_proxy: bool | None = None,
) -> Settings:
    if env_file:
        load_dotenv(env_file)
    else:
        load_dotenv()

    config_path = config_path or DEFAULT_DATA_DIR / "config.toml"
    raw = _read_toml(config_path)

    telegram_raw = raw.get("telegram", {})
    storage_raw = raw.get("storage", {})
    download_raw = raw.get("download", {})
    server_raw = raw.get("server", {})

    env_api_id = os.getenv("TGDL_API_ID")
    final_api_id = api_id or (int(env_api_id) if env_api_id else telegram_raw.get("api_id"))
    final_api_hash = api_hash or os.getenv("TGDL_API_HASH") or telegram_raw.get("api_hash")

    final_session = (
        session_path
        or (Path(os.environ["TGDL_SESSION_PATH"]) if os.getenv("TGDL_SESSION_PATH") else None)
        or telegram_raw.get("session_path")
        or DEFAULT_DATA_DIR / "tgdl.session"
    )
    final_db = (
        db_path
        or (Path(os.environ["TGDL_DB_PATH"]) if os.getenv("TGDL_DB_PATH") else None)
        or storage_raw.get("db_path")
        or DEFAULT_DATA_DIR / "tgdl.sqlite3"
    )
    final_download = (
        download_dir
        or (Path(os.environ["TGDL_DOWNLOAD_DIR"]) if os.getenv("TGDL_DOWNLOAD_DIR") else None)
        or storage_raw.get("download_dir")
        or DEFAULT_DATA_DIR / "downloads"
    )

    return Settings(
        telegram=TelegramConfig(
            api_id=final_api_id,
            api_hash=final_api_hash,
            session_path=_expand(final_session),
        ),
        storage=StorageConfig(db_path=_expand(final_db), download_dir=_expand(final_download)),
        download=DownloadConfig(
            workers=workers or int(os.getenv("TGDL_WORKERS") or download_raw.get("workers", 4)),
            max_retries=max_retries
            or int(os.getenv("TGDL_MAX_RETRIES") or download_raw.get("max_retries", 5)),
            request_size=int(download_raw.get("request_size", 524288)),
        ),
        server=ServerConfig(
            host=host or os.getenv("TGDL_SERVER_HOST") or server_raw.get("host", "127.0.0.1"),
            port=port or int(os.getenv("TGDL_SERVER_PORT") or server_raw.get("port", 8787)),
            enable_live_proxy=(
                enable_live_proxy
                if enable_live_proxy is not None
                else bool(server_raw.get("enable_live_proxy", False))
            ),
        ),
    )


def ensure_directories(settings: Settings) -> None:
    settings.telegram.session_path.parent.mkdir(parents=True, exist_ok=True)
    settings.storage.db_path.parent.mkdir(parents=True, exist_ok=True)
    settings.storage.download_dir.mkdir(parents=True, exist_ok=True)


from __future__ import annotations

import getpass
import os
from pathlib import Path
from typing import Any, AsyncIterator

from telethon import TelegramClient
from telethon.errors import SessionPasswordNeededError

from .config import TelegramConfig


class TelegramClientWrapper:
    def __init__(self, config: TelegramConfig):
        if config.api_id is None or not config.api_hash:
            raise ValueError("Telegram api_id and api_hash are required")
        self.config = config
        self.client = TelegramClient(str(config.session_path), config.api_id, config.api_hash)

    async def __aenter__(self) -> "TelegramClientWrapper":
        await self.client.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.client.disconnect()

    async def ensure_authorized(self) -> bool:
        return bool(await self.client.is_user_authorized())

    async def login(self) -> None:
        if await self.ensure_authorized():
            _chmod_owner_only(self.config.session_path)
            return
        phone = os.getenv("TGDL_PHONE") or input("Phone: ")
        await self.client.send_code_request(phone)
        code = getpass.getpass("Telegram code: ")
        try:
            await self.client.sign_in(phone=phone, code=code)
        except SessionPasswordNeededError:
            password = getpass.getpass("2FA password: ")
            await self.client.sign_in(password=password)
        _chmod_owner_only(self.config.session_path)

    async def resolve_channel(self, ref: str) -> Any:
        if isinstance(ref, str) and ref.lstrip("-").isdigit():
            try:
                return await self.client.get_entity(int(ref))
            except (TypeError, ValueError):
                pass
        return await self.client.get_entity(ref)

    async def list_channels(self, limit: int = 200) -> list[dict[str, Any]]:
        channels: list[dict[str, Any]] = []
        async for dialog in self.client.iter_dialogs(limit=limit):
            entity = dialog.entity
            if not (getattr(dialog, "is_channel", False) or getattr(dialog, "is_group", False)):
                continue
            username = getattr(entity, "username", None)
            ref = f"@{username}" if username else str(getattr(dialog, "id", getattr(entity, "id", "")))
            channels.append(
                {
                    "ref": ref,
                    "title": getattr(dialog, "name", None) or getattr(entity, "title", None) or ref,
                    "username": username,
                    "telegram_id": getattr(entity, "id", None),
                    "kind": "channel" if getattr(dialog, "is_channel", False) else "group",
                }
            )
        return channels

    async def iter_messages(
        self,
        entity: Any,
        *,
        min_id: int | None = None,
        max_id: int | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[Any]:
        kwargs: dict[str, Any] = {"limit": limit}
        if min_id is not None:
            kwargs["min_id"] = min_id
        if max_id is not None:
            kwargs["max_id"] = max_id
        async for message in self.client.iter_messages(entity, **kwargs):
            yield message

    async def get_message(self, channel_ref: str, message_id: int) -> Any:
        entity = await self.resolve_channel(channel_ref)
        return await self.client.get_messages(entity, ids=message_id)

    async def download_media(self, message: Any, part_path: Path) -> None:
        await self.client.download_media(message, file=str(part_path))

    async def download_thumbnail(self, message: Any) -> bytes | None:
        thumbnail = await self.client.download_media(message, file=bytes, thumb=0)
        return thumbnail if isinstance(thumbnail, bytes) else None

    async def iter_download(
        self,
        message: Any,
        *,
        offset: int = 0,
        request_size: int = 524288,
    ) -> AsyncIterator[bytes]:
        async for chunk in self.client.iter_download(message.media, offset=offset, request_size=request_size):
            yield chunk


def _chmod_owner_only(path: Path) -> None:
    try:
        path.chmod(0o600)
    except OSError:
        pass

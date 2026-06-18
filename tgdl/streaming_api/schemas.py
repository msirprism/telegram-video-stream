from __future__ import annotations

from pydantic import BaseModel


class PriorityUpdate(BaseModel):
    priority: int


class DownloadRequest(BaseModel):
    priority: int | None = None


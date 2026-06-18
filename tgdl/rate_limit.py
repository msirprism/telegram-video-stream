from __future__ import annotations

import asyncio
import random
from typing import Any


def flood_wait_seconds(exc: BaseException) -> int | None:
    for attr in ("seconds", "value"):
        value = getattr(exc, attr, None)
        if isinstance(value, int):
            return value
    name = exc.__class__.__name__.lower()
    if "flood" in name and getattr(exc, "args", None):
        for arg in exc.args:
            if isinstance(arg, int):
                return arg
    return None


async def sleep_for_retry(attempt: int, exc: BaseException) -> None:
    flood_wait = flood_wait_seconds(exc)
    if flood_wait is not None:
        await asyncio.sleep(flood_wait + random.uniform(0.25, 1.5))
        return
    await asyncio.sleep(min(60, 2**attempt) + random.uniform(0.1, 0.5))


from __future__ import annotations

import logging
import re
from typing import Iterable


SECRET_PATTERNS: Iterable[re.Pattern[str]] = (
    re.compile(r"(?i)(api_hash|token|session|string|code|password)=([^&\s]+)"),
    re.compile(r"\+?\d[\d\s().-]{7,}\d"),
)


class RedactingFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        rendered = super().format(record)
        for pattern in SECRET_PATTERNS:
            if pattern.groups >= 2:
                rendered = pattern.sub(r"\1=<redacted>", rendered)
            else:
                rendered = pattern.sub("<redacted>", rendered)
        return rendered


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(RedactingFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level.upper())


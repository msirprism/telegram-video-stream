from __future__ import annotations

import shutil
from pathlib import Path

from .naming import build_output_path


def ensure_space(path: Path, expected_size: int | None) -> None:
    if expected_size is None:
        return
    usage = shutil.disk_usage(path.parent if path.parent.exists() else path.parent.parent)
    if usage.free < expected_size:
        raise OSError(f"disk full: need {expected_size} bytes, have {usage.free}")


def paths_for_job(download_dir: Path, job: dict) -> tuple[Path, Path]:
    final_path = Path(job["output_path"]) if job.get("output_path") else build_output_path(download_dir, job)
    return final_path, final_path.with_suffix(final_path.suffix + ".part")


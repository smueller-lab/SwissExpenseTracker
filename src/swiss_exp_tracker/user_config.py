from __future__ import annotations

import os

from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

_raw = os.getenv("DATA_DIR")
if not _raw:
    raise RuntimeError(
        "DATA_DIR is not set — add it to your .env file pointing to the folder that contains your lnd/ directory."
    )

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def resolve_data_dir(raw: str) -> Path:
    """Return raw as an absolute path; relative paths resolve against PROJECT_ROOT, not the cwd."""
    path = Path(raw).expanduser()
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


DIR_DATA = resolve_data_dir(_raw)

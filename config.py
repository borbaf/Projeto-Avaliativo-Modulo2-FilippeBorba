# -*- coding: utf-8 -*-
"""Central settings for the PNCP ETL project (module 2, sprint 1).

Ports the module 1 config module with the same contract: the .env file in the
project root fills the process environment, and database parameters are
exposed through POSTGRES_CONFIG. Values already set in the environment keep
priority over the file, so docker compose or a runner can override anything.
"""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
ENV_FILE = PROJECT_ROOT / ".env"

RAW_DIR = PROJECT_ROOT / "data" / "raw"
SAMPLE_DIR = PROJECT_ROOT / "data" / "samples"
OUTPUT_DIR = PROJECT_ROOT / "output"
EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidencias"

SCHEMA = "controladoria"


def load_env(path: Path = ENV_FILE) -> None:
    """Load key=value pairs from a .env file into the process environment.

    Blank lines, comment lines starting with # and lines without an equal
    sign are ignored. Existing environment variables keep priority, so the
    file only fills gaps.

    Args:
        path: Path to the environment file. An absent file is not an error.

    Returns:
        None.

    Raises:
        OSError: If the file exists but cannot be read.
    """
    if not path.exists():
        return
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


load_env()

POSTGRES_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": int(os.environ.get("POSTGRES_PORT", "5433")),
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ.get("POSTGRES_PASSWORD", ""),
    "dbname": os.environ.get("POSTGRES_DATABASE", "pncp_controladoria"),
}
# -*- coding: utf-8 -*-
r"""Rebuild the reduced samples from the raw extracts.

The samples are derived artefacts kept under version control to prove the
structure, the encoding and the delimiter of the source. A line based cut is
unsafe because the raw extracts hold quoted fields with embedded newlines:
itens.csv carries 965 of them inside descricao and compras.csv carries 240
inside objeto_compra. This script reads with a real CSV parser and writes the
header plus SAMPLE_ROWS records.

Usage:
    python .\00_gerar_amostras.py
"""
from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

LOGGER = logging.getLogger("samples")

RAW_DIR = Path("data/raw")
SAMPLE_DIR = Path("data/samples")
EXTRACTS: tuple[str, ...] = ("compras.csv", "itens.csv", "resultados.csv")
SAMPLE_ROWS = 20


def build_sample(source: Path, target: Path, rows: int) -> int:
    """Write a reduced sample of a raw extract using a CSV parser.

    Args:
        source: Raw extract path.
        target: Sample path to write.
        rows: Number of data records to keep.

    Returns:
        Number of data records written.

    Raises:
        FileNotFoundError: If the raw extract is missing.
    """
    if not source.exists():
        raise FileNotFoundError(f"raw extract not found: {source}")
    frame = pd.read_csv(source, dtype=str, keep_default_na=False, encoding="utf-8")
    sample = frame.head(rows)
    sample.to_csv(target, index=False, encoding="utf-8")
    return len(sample)


def main() -> int:
    """Regenerate every sample and log the record count.

    Returns:
        Process exit code, 0 on success.

    Raises:
        None. Errors propagate with the traceback for diagnosis.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    for name in EXTRACTS:
        written = build_sample(RAW_DIR / name, SAMPLE_DIR / name, SAMPLE_ROWS)
        LOGGER.info("sample=%s records=%s", name, written)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
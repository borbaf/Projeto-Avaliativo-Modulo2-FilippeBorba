r"""PNCP procurement ETL pipeline.

Module 2, Sprint 1 (M2S04). The pipeline reads the three raw PNCP extracts
without modifying them, applies the cleansing and business rules documented in
the README and loads a star schema into the PostgreSQL database
pncp_controladoria.

Stages:
    1. Extract: read compras.csv, itens.csv and resultados.csv as text.
    2. Clean: normalise text, numbers, dates, documents and flags.
    3. Build: create the seven dimensions and the fact table.
    4. Load: truncate and reload the schema controladoria, idempotent.

Usage:
    python .\02_etl_pncp.py --raw .\data\raw --output .\output --no-load
    python .\02_etl_pncp.py --raw .\data\raw --output .\output

Environment variables:
    POSTGRES_HOST, POSTGRES_PORT, POSTGRES_USER, POSTGRES_PASSWORD,
    POSTGRES_DATABASE, read by config.py from the .env file.
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import re
import unicodedata
from datetime import datetime
from pathlib import Path
from typing import Sequence

import numpy as np
import pandas as pd
import psycopg2
from psycopg2 import sql as pg_sql
from config import POSTGRES_CONFIG

LOGGER = logging.getLogger("etl_pncp")

SENTINELS: frozenset[str] = frozenset({
    "", "-", "--", "0", "n/a", "na", "null", "none", "nan",
    "nao informado", "nao se aplica", "sem informacao", "sem informacoes",
})

DATE_FORMATS: tuple[str, ...] = (
    "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%Y/%m/%d",
    "%d.%m.%Y", "%d/%m/%Y %H:%M", "%d/%m/%Y", "%d-%m-%Y", "%Y%m%d",
)

UF_TO_REGION: dict[str, str] = {
    "AC": "Norte", "AP": "Norte", "AM": "Norte", "PA": "Norte", "RO": "Norte",
    "RR": "Norte", "TO": "Norte", "AL": "Nordeste", "BA": "Nordeste",
    "CE": "Nordeste", "MA": "Nordeste", "PB": "Nordeste", "PE": "Nordeste",
    "PI": "Nordeste", "RN": "Nordeste", "SE": "Nordeste", "DF": "Centro-Oeste",
    "GO": "Centro-Oeste", "MT": "Centro-Oeste", "MS": "Centro-Oeste",
    "ES": "Sudeste", "MG": "Sudeste", "RJ": "Sudeste", "SP": "Sudeste",
    "PR": "Sul", "RS": "Sul", "SC": "Sul",
}

UNIT_ALIASES: dict[str, str] = {
    "UNIDADE": "UNIDADE", "UNID": "UNIDADE", "UN": "UNIDADE",
    "UND": "UNIDADE", "UNID.": "UNIDADE", "UND.": "UNIDADE",
    "UNIDADE(S)": "UNIDADE", "MES": "MES", "MESES": "MES",
    "M2": "METRO QUADRADO", "METRO QUADRADO": "METRO QUADRADO",
    "M3": "METRO CUBICO", "METRO CUBICO": "METRO CUBICO",
    "HORA": "HORA", "H": "HORA", "DIARIA": "DIARIA", "DIA": "DIA",
}

MONTH_NAMES: dict[int, str] = {
    1: "Janeiro", 2: "Fevereiro", 3: "Marco", 4: "Abril", 5: "Maio",
    6: "Junho", 7: "Julho", 8: "Agosto", 9: "Setembro", 10: "Outubro",
    11: "Novembro", 12: "Dezembro",
}

SCHEMA = "controladoria"
FACT_TABLE = "fato_item_contratado"
LOAD_ORDER: tuple[str, ...] = (
    "dim_tempo", "dim_orgao", "dim_fornecedor", "dim_modalidade",
    "dim_localidade", "dim_item", "dim_compra",
)
KNOWN_TABLES: frozenset[str] = frozenset(LOAD_ORDER) | {FACT_TABLE}
IDENTITY_COLUMNS: dict[str, str] = {
    "dim_orgao": "sk_orgao", "dim_fornecedor": "sk_fornecedor",
    "dim_modalidade": "sk_modalidade", "dim_localidade": "sk_localidade",
    "dim_item": "sk_item", "dim_compra": "sk_compra",
}
MANDATORY_FACT_KEYS: tuple[str, ...] = (
    "sk_orgao", "sk_fornecedor", "sk_modalidade", "sk_localidade",
)
PERSON_TYPES: frozenset[str] = frozenset({"PJ", "PF", "PE"})
UNKNOWN_TEXT = "NAO INFORMADO"

# Operational calendar window. Dates outside this range are sentinel
# values published by the PNCP and never represent a real event.
CALENDAR_START = pd.Timestamp("2000-01-01")
CALENDAR_END = pd.Timestamp("2027-12-31")


def sanitize_date_window(series: pd.Series, column: str) -> pd.Series:
    """Null out dates outside the operational calendar window.

    Args:
        series: Datetime series already parsed.
        column: Column name used in the log line.

    Returns:
        Series with out of window values replaced by NaT.

    Raises:
        None.
    """
    inside = series.between(CALENDAR_START, CALENDAR_END)
    removed = int((series.notna() & ~inside).sum())
    if removed:
        valid = series[series.notna()]
        LOGGER.warning(
            "rule=date_out_of_window column=%s rows=%s min=%s max=%s",
            column, removed, valid.min(), valid.max())
    return series.where(inside)


class EtlError(Exception):
    """Base class for every error raised by this pipeline."""


class MissingSourceFileError(EtlError):
    """Raised when a required raw extract is absent from the raw folder."""


class RequiredKeyError(EtlError):
    """Raised when the fact frame carries nulls in mandatory dimension keys."""


# --------------------------------------------------------------- helpers

def normalize_text(value: object) -> str | None:
    """Return a case and accent insensitive key for comparison.

    Args:
        value: Raw cell content.

    Returns:
        Lowercase ASCII key with collapsed spaces, or None when empty.

    Raises:
        None.
    """
    if value is None:
        return None
    if isinstance(value, float) and np.isnan(value):
        return None
    text = unicodedata.normalize("NFKD", str(value))
    text = text.encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"\s+", " ", text).strip().lower()
    return text or None


def is_sentinel(value: object) -> bool:
    """Tell whether a cell holds an empty marker instead of data.

    Args:
        value: Raw cell content.

    Returns:
        True when the cell is empty or matches the sentinel list.

    Raises:
        None.
    """
    key = normalize_text(value)
    return key is None or key in SENTINELS


def clean_descriptive(value: object) -> str | None:
    """Strip and collapse spaces while preserving case and accents.

    Args:
        value: Raw cell content.

    Returns:
        Cleaned string, or None when the cell is empty.

    Raises:
        None.
    """
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return None
    text = re.sub(r"\s+", " ", str(value).replace("\u00a0", " ")).strip()
    return text or None


def parse_number(value: object) -> float | None:
    """Convert a mixed format number held as text into float.

    Rules: when both separators exist, the rightmost is the decimal mark.
    A lone comma is always decimal, the pt-BR convention. A lone dot is a
    thousand mark when it is followed by exactly three digits and preceded
    by a non zero head.

    Args:
        value: Raw cell content, text or numeric.

    Returns:
        Parsed float, or None when the cell is empty, a sentinel or not
        parseable.

    Raises:
        None. Conversion failures return None.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float, np.integer, np.floating)):
        return None if pd.isna(value) else float(value)

    text = str(value).replace("\u00a0", " ").strip()
    if is_sentinel(text):
        return None

    negative = text.startswith("(") and text.endswith(")")
    text = re.sub(r"[Rr]\$|\s", "", text).strip("()")
    if not text:
        return None

    has_dot = "." in text
    has_comma = "," in text

    if has_dot and has_comma:
        if text.rfind(",") > text.rfind("."):
            text = text.replace(".", "").replace(",", ".")
        else:
            text = text.replace(",", "")
    elif has_comma:
        text = text.replace(".", "").replace(",", ".")
    elif has_dot:
        parts = text.split(".")
        if len(parts) > 2:
            text = text.replace(".", "")
        elif len(parts) == 2:
            head, tail = parts
            if head not in ("", "0") and len(tail) == 3:
                text = head + tail

    text = re.sub(r"[^0-9.\-]", "", text)
    if text in ("", "-", ".", "-."):
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return -number if negative else number


def parse_date(value: object) -> pd.Timestamp | None:
    """Parse a date held in any format observed in the raw extracts.

    Args:
        value: Raw cell content.

    Returns:
        Parsed timestamp, or None when the cell is empty or not a date.

    Raises:
        None. Unparseable dates return None instead of a fake date.
    """
    if value is None or is_sentinel(value):
        return None
    text = str(value).strip()
    for fmt in DATE_FORMATS:
        try:
            return pd.Timestamp(datetime.strptime(text, fmt))
        except (ValueError, TypeError):
            continue
    parsed = pd.to_datetime(text, errors="coerce", dayfirst=True)
    return None if pd.isna(parsed) else parsed


def normalize_document(value: object, lengths: tuple[int, ...] = (11, 14)) -> str | None:
    """Remove document mask characters and validate the digit count.

    Args:
        value: Raw document string, masked or not.
        lengths: Accepted digit counts.

    Returns:
        Digits only, or None when the length is not accepted.

    Raises:
        None.
    """
    if is_sentinel(value):
        return None
    digits = re.sub(r"\D", "", str(value))
    return digits if len(digits) in lengths else None


def normalize_size(value: object) -> str:
    """Map supplier size variants to a controlled vocabulary.

    Args:
        value: Raw supplier size.

    Returns:
        One of ME, EPP, DEMAIS or NAO INFORMADO.

    Raises:
        None.
    """
    key = normalize_text(value)
    if key in ("me", "microempresa", "micro empresa"):
        return "ME"
    if key in ("epp", "empresa de pequeno porte"):
        return "EPP"
    if key in ("demais", "demais portes", "grande", "media"):
        return "DEMAIS"
    return UNKNOWN_TEXT


def normalize_unit(value: object) -> str | None:
    """Map measurement unit variants to a single spelling.

    Args:
        value: Raw measurement unit.

    Returns:
        Normalised unit, or None when empty.

    Raises:
        None.
    """
    key = normalize_text(value)
    if key is None or key in SENTINELS:
        return None
    return UNIT_ALIASES.get(key.upper(), key.upper())


def to_bool(value: object) -> bool:
    """Convert boolean flags written as text.

    Args:
        value: Raw flag.

    Returns:
        True for true, 1, sim, t or s, case insensitive.

    Raises:
        None.
    """
    return normalize_text(value) in ("true", "1", "sim", "t", "s")


def require_columns(frame: pd.DataFrame, columns: set[str], origin: str) -> None:
    """Validate that a raw frame carries every expected column.

    Args:
        frame: Raw frame.
        columns: Expected column names.
        origin: File name used in the error message.

    Returns:
        None.

    Raises:
        KeyError: If at least one column is missing.
    """
    missing = columns - set(frame.columns)
    if missing:
        raise KeyError(f"{origin} is missing columns: {sorted(missing)}")


# -------------------------------------------------------------- extract
def read_raw(folder: Path) -> dict[str, pd.DataFrame]:
    """Read the three raw extracts as text without changing any file.

    Args:
        folder: Folder holding compras.csv, itens.csv and resultados.csv.

    Returns:
        Mapping of extract name to frame.

    Raises:
        MissingSourceFileError: If an extract is absent.
    """
    files = {
        "resultados": folder / "resultados.csv",
        "itens": folder / "itens.csv",
        "compras": folder / "compras.csv",
    }
    frames: dict[str, pd.DataFrame] = {}
    for name, path in files.items():
        if not path.exists():
            raise MissingSourceFileError(f"raw extract not found: {path}")
        frames[name] = pd.read_csv(
            path, dtype=str, keep_default_na=False, encoding="utf-8")
        LOGGER.info("extract=%s rows=%s columns=%s",
                    name, len(frames[name]), len(frames[name].columns))
    return frames


# --------------------------------------------------------------- clean
def clean_resultados(frame: pd.DataFrame) -> pd.DataFrame:
    """Clean the resultados extract and quarantine impossible item numbers.

    Args:
        frame: Raw resultados frame.

    Returns:
        New frame with typed columns, dates and quarantined item numbers.

    Raises:
        KeyError: If an expected source column is missing.
    """
    require_columns(frame, {
        "numero_controle_pncp", "numero_item", "sequencial_resultado",
        "ordem_classificacao_srp", "ni_fornecedor", "tipo_pessoa",
        "nome_fornecedor", "porte", "quantidade_homologada",
        "valor_unitario_homologado", "valor_total_homologado",
        "data_resultado", "data_cancelamento",
    }, "resultados.csv")

    frame = frame.copy()
    frame["numero_controle_pncp"] = frame["numero_controle_pncp"].map(clean_descriptive)
    frame["numero_item"] = pd.to_numeric(frame["numero_item"], errors="coerce").astype("Int64")
    frame["sequencial_resultado"] = pd.to_numeric(
        frame["sequencial_resultado"], errors="coerce").astype("Int64")
    frame["ordem_classificacao_srp"] = pd.to_numeric(
        frame["ordem_classificacao_srp"].map(parse_number), errors="coerce").astype("Int64")

    money_in_quantity = frame["quantidade_homologada"].astype(str).str.contains(r"R\$")
    LOGGER.info("rule=quantity_with_currency rows=%s", int(money_in_quantity.sum()))

    for column in ("quantidade_homologada", "valor_unitario_homologado",
                   "valor_total_homologado"):
        frame[column] = pd.to_numeric(frame[column].map(parse_number), errors="coerce")

    frame["ni_fornecedor"] = frame["ni_fornecedor"].map(normalize_document)
    frame["tipo_pessoa"] = frame["tipo_pessoa"].map(
        lambda v: (normalize_text(v) or "")[:2].upper() or None)
    frame["tipo_pessoa"] = frame["tipo_pessoa"].where(
        frame["tipo_pessoa"].isin(PERSON_TYPES), None)
    frame["nome_fornecedor"] = frame["nome_fornecedor"].map(clean_descriptive)
    frame["porte"] = frame["porte"].map(normalize_size)

    frame["data_resultado"] = sanitize_date_window(
        pd.to_datetime(frame["data_resultado"].map(parse_date), errors="coerce"),
        "data_resultado")
    frame["data_cancelamento"] = sanitize_date_window(
        pd.to_datetime(frame["data_cancelamento"].map(parse_date), errors="coerce"),
        "data_cancelamento")

    out_of_range = (
        frame["numero_item"].notna()
        & ~frame["numero_item"].between(1, 99_999).fillna(False)
    ).to_numpy(dtype=bool)
    LOGGER.info("rule=item_number_quarantine rows=%s", int(out_of_range.sum()))
    frame.loc[out_of_range, "numero_item"] = pd.NA
    return frame


def clean_itens(frame: pd.DataFrame) -> pd.DataFrame:
    """Clean the itens extract.

    Args:
        frame: Raw itens frame.

    Returns:
        New frame with typed columns and normalised units.

    Raises:
        KeyError: If an expected source column is missing.
    """
    require_columns(frame, {
        "numero_controle_pncp", "numero_item", "descricao", "material_ou_servico",
        "categoria_item", "quantidade", "unidade_medida",
        "valor_unitario_estimado", "valor_total_estimado", "sigiloso",
        "situacao_item", "criterio_julgamento",
    }, "itens.csv")

    frame = frame.copy()
    frame["numero_controle_pncp"] = frame["numero_controle_pncp"].map(clean_descriptive)
    frame["numero_item"] = pd.to_numeric(frame["numero_item"], errors="coerce").astype("Int64")
    frame["descricao"] = frame["descricao"].map(clean_descriptive)
    frame["material_ou_servico"] = frame["material_ou_servico"].map(
        lambda v: {"servico": "SERVICO", "material": "MATERIAL"}.get(
            normalize_text(v) or ""))
    frame["categoria_item"] = frame["categoria_item"].map(clean_descriptive)
    frame["quantidade_estimada"] = pd.to_numeric(
        frame["quantidade"].map(parse_number), errors="coerce")
    frame["unidade_medida"] = frame["unidade_medida"].map(normalize_unit)
    frame["valor_unitario_estimado"] = pd.to_numeric(
        frame["valor_unitario_estimado"].map(parse_number), errors="coerce")
    frame["valor_total_estimado"] = pd.to_numeric(
        frame["valor_total_estimado"].map(parse_number), errors="coerce")
    frame["sigiloso"] = frame["sigiloso"].map(to_bool)
    frame["situacao_item"] = frame["situacao_item"].map(
        lambda v: UNKNOWN_TEXT if is_sentinel(v) else clean_descriptive(v).upper())
    frame["criterio_julgamento"] = frame["criterio_julgamento"].map(
        lambda v: None if is_sentinel(v) else clean_descriptive(v))

    out_of_range = (
        frame["numero_item"].notna()
        & ~frame["numero_item"].between(1, 99_999).fillna(False)
    ).to_numpy(dtype=bool)
    LOGGER.info("rule=item_quarantine_itens rows=%s", int(out_of_range.sum()))
    frame.loc[out_of_range, "numero_item"] = pd.NA
    return frame


def clean_compras(frame: pd.DataFrame) -> pd.DataFrame:
    """Clean the compras extract.

    Args:
        frame: Raw compras frame.

    Returns:
        New frame with typed columns, dates and region lookup.

    Raises:
        KeyError: If an expected source column is missing.
    """
    require_columns(frame, {
        "numero_controle_pncp", "ano_compra", "sequencial_compra", "numero_compra",
        "processo", "objeto_compra", "srp", "cnpj_orgao", "razao_social_orgao",
        "poder_id", "esfera_id", "uf_sigla", "uf_nome", "municipio", "cod_ibge",
        "nome_unidade", "modalidade_id", "modalidade_nome", "modo_disputa",
        "situacao_compra", "valor_total_estimado", "valor_total_homologado",
        "data_publicacao", "data_abertura_proposta", "data_encerramento_proposta",
    }, "compras.csv")

    frame = frame.copy()
    frame["numero_controle_pncp"] = frame["numero_controle_pncp"].map(clean_descriptive)
    frame["cnpj_orgao"] = frame["cnpj_orgao"].map(lambda v: normalize_document(v, (14,)))
    frame["razao_social_orgao"] = frame["razao_social_orgao"].map(clean_descriptive)
    frame["nome_unidade"] = frame["nome_unidade"].map(clean_descriptive).fillna(UNKNOWN_TEXT)
    frame["municipio"] = frame["municipio"].map(clean_descriptive)
    frame["uf_sigla"] = frame["uf_sigla"].map(
        lambda v: (normalize_text(v) or "").upper() or None)
    frame["uf_nome"] = frame["uf_nome"].map(clean_descriptive)
    frame["regiao"] = frame["uf_sigla"].map(UF_TO_REGION).fillna(UNKNOWN_TEXT)
    frame["cod_ibge"] = pd.to_numeric(frame["cod_ibge"], errors="coerce").astype("Int64")
    frame["modalidade_id"] = pd.to_numeric(
        frame["modalidade_id"], errors="coerce").astype("Int64")
    frame["modalidade_nome"] = frame["modalidade_nome"].map(clean_descriptive)
    frame["modo_disputa"] = frame["modo_disputa"].map(
        lambda v: UNKNOWN_TEXT if is_sentinel(v) else clean_descriptive(v).upper())
    frame["situacao_compra"] = frame["situacao_compra"].map(clean_descriptive)
    frame["objeto_compra"] = frame["objeto_compra"].map(clean_descriptive)
    frame["processo"] = frame["processo"].map(
        lambda v: None if is_sentinel(v) else clean_descriptive(v))
    frame["numero_compra"] = frame["numero_compra"].map(clean_descriptive)
    frame["srp"] = frame["srp"].map(to_bool)
    frame["ano_compra"] = pd.to_numeric(frame["ano_compra"], errors="coerce").astype("Int64")
    frame["sequencial_compra"] = pd.to_numeric(
        frame["sequencial_compra"], errors="coerce").astype("Int64")
    frame["valor_total_estimado"] = pd.to_numeric(
        frame["valor_total_estimado"].map(parse_number), errors="coerce")
    frame["valor_total_homologado"] = pd.to_numeric(
        frame["valor_total_homologado"].map(parse_number), errors="coerce")
    for column in ("data_publicacao", "data_abertura_proposta",
                   "data_encerramento_proposta"):
        frame[column] = sanitize_date_window(
            pd.to_datetime(frame[column].map(parse_date), errors="coerce"), column)
    return frame


# --------------------------------------------------------------- build
def build_dimensions(compras: pd.DataFrame, itens: pd.DataFrame,
                     resultados: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Build the seven dimensions with surrogate keys already assigned.

    Text columns declared NOT NULL in the schema are filled with the
    UNKNOWN_TEXT marker, so that a valid key with an empty description never
    breaks the load.

    Args:
        compras: Cleaned compras frame.
        itens: Cleaned itens frame.
        resultados: Cleaned resultados frame.

    Returns:
        Mapping of dimension name to frame, each starting with its sk column.

    Raises:
        None.
    """
    dims: dict[str, pd.DataFrame] = {}

    supplier = resultados.dropna(subset=["ni_fornecedor"]).copy()
    supplier["_name_length"] = supplier["nome_fornecedor"].fillna("").str.len()
    supplier = supplier.sort_values(
        ["ni_fornecedor", "_name_length"], ascending=[True, False])
    supplier = supplier.drop_duplicates("ni_fornecedor")
    supplier["nome_fornecedor"] = supplier["nome_fornecedor"].fillna(UNKNOWN_TEXT)
    dim = (supplier[["ni_fornecedor", "tipo_pessoa", "nome_fornecedor", "porte"]]
           .reset_index(drop=True))
    dim.insert(0, "sk_fornecedor", np.arange(1, len(dim) + 1))
    dims["dim_fornecedor"] = dim

    body = compras.dropna(subset=["cnpj_orgao"]).copy()
    body["_name_length"] = body["razao_social_orgao"].fillna("").str.len()
    body = body.sort_values(
        ["cnpj_orgao", "nome_unidade", "_name_length"], ascending=[True, True, False])
    body = body.drop_duplicates(["cnpj_orgao", "nome_unidade"])
    body["razao_social_orgao"] = body["razao_social_orgao"].fillna(UNKNOWN_TEXT)
    dim = (body[["cnpj_orgao", "razao_social_orgao", "nome_unidade",
                 "poder_id", "esfera_id"]]
           .rename(columns={"razao_social_orgao": "razao_social"})
           .reset_index(drop=True))
    dim.insert(0, "sk_orgao", np.arange(1, len(dim) + 1))
    dims["dim_orgao"] = dim

    modal = compras.dropna(subset=["modalidade_id"]).drop_duplicates("modalidade_id")
    modal = modal.sort_values("modalidade_id").reset_index(drop=True)
    modal["modalidade_nome"] = modal["modalidade_nome"].fillna(UNKNOWN_TEXT)
    dim = modal[["modalidade_id", "modalidade_nome"]]
    dim.insert(0, "sk_modalidade", np.arange(1, len(dim) + 1))
    dims["dim_modalidade"] = dim

    place = compras.dropna(subset=["cod_ibge"]).drop_duplicates("cod_ibge")
    place = place.sort_values("cod_ibge").reset_index(drop=True)
    for column in ("municipio", "uf_sigla", "uf_nome", "regiao"):
        place[column] = place[column].fillna(UNKNOWN_TEXT)
    dim = place[["cod_ibge", "municipio", "uf_sigla", "uf_nome", "regiao"]]
    dim.insert(0, "sk_localidade", np.arange(1, len(dim) + 1))
    dims["dim_localidade"] = dim

    items = itens.dropna(subset=["numero_item"]).drop_duplicates(
        ["numero_controle_pncp", "numero_item"]).reset_index(drop=True)
    dim = items[["numero_controle_pncp", "numero_item", "descricao",
                 "material_ou_servico", "categoria_item", "unidade_medida",
                 "criterio_julgamento", "sigiloso", "situacao_item"]]
    dim.insert(0, "sk_item", np.arange(1, len(dim) + 1))
    dims["dim_item"] = dim

    dates = pd.concat([
        resultados["data_resultado"], compras["data_publicacao"],
        compras["data_abertura_proposta"], compras["data_encerramento_proposta"],
    ]).dropna()
    calendar = pd.date_range(dates.min().date(), dates.max().date(), freq="D")
    LOGGER.info("calendar_range=%s..%s days=%s",
                calendar.min().date(), calendar.max().date(), len(calendar))
    dims["dim_tempo"] = pd.DataFrame({
        "sk_tempo": pd.to_numeric(calendar.strftime("%Y%m%d")).astype(int),
        "data": calendar.date,
        "ano": calendar.year.to_numpy(),
        "trimestre": ((calendar.month - 1) // 3 + 1).to_numpy(),
        "mes": calendar.month.to_numpy(),
        "nome_mes": [MONTH_NAMES[month] for month in calendar.month],
        "ano_mes": calendar.strftime("%Y-%m"),
        "semana_iso": calendar.isocalendar().week.to_numpy().astype(int),
        "dia_semana": calendar.day_of_week.to_numpy() + 1,
    })

    header = compras.drop_duplicates("numero_controle_pncp").copy()
    header = header.merge(
        dims["dim_orgao"][["cnpj_orgao", "nome_unidade", "sk_orgao"]],
        on=["cnpj_orgao", "nome_unidade"], how="left")
    header = header.merge(
        dims["dim_modalidade"][["modalidade_id", "sk_modalidade"]],
        on="modalidade_id", how="left")
    header = header.merge(
        dims["dim_localidade"][["cod_ibge", "sk_localidade"]],
        on="cod_ibge", how="left")
    header = header[[
        "numero_controle_pncp", "ano_compra", "sequencial_compra", "numero_compra",
        "processo", "objeto_compra", "srp", "situacao_compra", "modo_disputa",
        "data_publicacao", "data_abertura_proposta", "data_encerramento_proposta",
        "valor_total_estimado", "valor_total_homologado",
        "sk_orgao", "sk_modalidade", "sk_localidade"]].reset_index(drop=True)
    for column in ("sk_orgao", "sk_modalidade", "sk_localidade"):
        header[column] = header[column].astype("Int64")
    header.insert(0, "sk_compra", np.arange(1, len(header) + 1))
    for column in ("data_publicacao", "data_abertura_proposta",
                   "data_encerramento_proposta"):
        header[column] = header[column].dt.date
    dims["dim_compra"] = header

    for name, frame in dims.items():
        LOGGER.info("dimension=%s rows=%s", name, len(frame))
    return dims


def build_fact(resultados: pd.DataFrame, itens: pd.DataFrame,
               dims: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Build the fact table applying the business rules.

    Args:
        resultados: Cleaned resultados frame.
        itens: Cleaned itens frame.
        dims: Dimensions already carrying surrogate keys.

    Returns:
        Fact frame with one row per awarded result.

    Raises:
        None. Discarded rows are counted and logged.
    """
    fact = resultados.copy()
    lookup = itens.loc[itens["numero_item"].notna(), [
        "numero_controle_pncp", "numero_item", "descricao", "unidade_medida",
        "material_ou_servico", "quantidade_estimada",
        "valor_unitario_estimado", "valor_total_estimado"]]
    duplicated = int(lookup.duplicated(
        ["numero_controle_pncp", "numero_item"]).sum())
    if duplicated:
        LOGGER.warning("rule=item_key_duplicated rows=%s", duplicated)
    lookup = lookup.drop_duplicates(["numero_controle_pncp", "numero_item"])
    fact = fact.merge(
        lookup,
        on=["numero_controle_pncp", "numero_item"], how="left",
        validate="many_to_one")
    fact = fact.merge(
        dims["dim_compra"][["numero_controle_pncp", "sk_compra", "sk_orgao",
                            "sk_modalidade", "sk_localidade"]],
        on="numero_controle_pncp", how="left", validate="many_to_one")
    fact = fact.merge(
        dims["dim_item"][["numero_controle_pncp", "numero_item", "sk_item"]],
        on=["numero_controle_pncp", "numero_item"], how="left",
        validate="many_to_one")
    fact = fact.merge(
        dims["dim_fornecedor"][["ni_fornecedor", "sk_fornecedor"]],
        on="ni_fornecedor", how="left", validate="many_to_one")

    fact["sk_tempo"] = pd.to_numeric(
        fact["data_resultado"].dt.strftime("%Y%m%d"), errors="coerce").astype("Int64")

    quantity = fact["quantidade_homologada"].fillna(0).astype("float64")
    unit_price = fact["valor_unitario_homologado"].fillna(0).astype("float64")
    computed_total = (quantity * unit_price).astype("float64")
    file_total = fact["valor_total_homologado"].fillna(0).astype("float64")

    fact["origem_valor_total"] = np.where(file_total > 0, "ARQUIVO", "RECALCULADO")
    fact["valor_total_homologado"] = np.where(file_total > 0, file_total, computed_total)

    reference = computed_total.abs().clip(lower=1e-9)
    fact["desvio_absoluto"] = (fact["valor_total_homologado"] - computed_total).round(2)
    fact["desvio_percentual"] = np.clip(
        (fact["desvio_absoluto"] / reference) * 100, -1e9, 1e9).round(4)
    fact["flag_divergencia_valor"] = (
        (computed_total > 0) & (fact["valor_total_homologado"] > 0)
        & (fact["desvio_absoluto"].abs() > 0.01 * reference))

    fact["flag_resultado_cancelado"] = fact["data_cancelamento"].notna()
    fact["flag_item_comparavel"] = (
        (quantity > 0) & (unit_price > 0)
        & fact["unidade_medida"].notna() & fact["descricao"].notna()
        & ~fact["flag_resultado_cancelado"])

    fact["perfil_gasto"] = fact["material_ou_servico"].fillna("NAO CLASSIFICADO")
    bins = [-np.inf, 10_000, 100_000, 1_000_000, np.inf]
    labels = ["ATE 10 MIL", "10 A 100 MIL", "100 MIL A 1 MILHAO", "ACIMA DE 1 MILHAO"]
    fact["faixa_valor"] = pd.cut(
        fact["valor_total_homologado"].astype("float64"),
        bins=bins, labels=labels, right=False).astype("object").fillna("SEM VALOR")

    valid = (
        (fact["valor_total_homologado"] > 0)
        & fact["data_resultado"].notna()
        & fact["numero_item"].notna()
        & fact["sequencial_resultado"].notna())
    LOGGER.info("rule=valid_result rows=%s", int(valid.sum()))

    missing_key = valid & fact[list(MANDATORY_FACT_KEYS)].isna().any(axis=1)
    if missing_key.any():
        LOGGER.warning("rule=missing_mandatory_key rows=%s", int(missing_key.sum()))
        for key in MANDATORY_FACT_KEYS:
            nulls_key = int((valid & fact[key].isna()).sum())
            if nulls_key:
                LOGGER.warning("rule=missing_key_detail key=%s rows=%s", key, nulls_key)
    valid = (valid & ~missing_key).to_numpy(dtype=bool)

    columns = [
        "numero_controle_pncp", "numero_item", "sequencial_resultado",
        "sk_orgao", "sk_fornecedor", "sk_modalidade", "sk_localidade",
        "sk_item", "sk_compra", "sk_tempo",
        "quantidade_homologada", "valor_unitario_homologado",
        "valor_total_homologado", "quantidade_estimada",
        "valor_unitario_estimado", "valor_total_estimado",
        "desvio_absoluto", "desvio_percentual", "origem_valor_total",
        "flag_divergencia_valor", "flag_resultado_cancelado",
        "flag_item_comparavel", "perfil_gasto", "faixa_valor",
    ]
    fact = fact.loc[valid, columns].copy()
    for column in (*MANDATORY_FACT_KEYS, "sk_item", "sk_compra", "sk_tempo"):
        fact[column] = fact[column].astype("Int64")
    LOGGER.info("rule=fact_rows_after_rules rows=%s", len(fact))
    return fact.reset_index(drop=True)


def build_report(dims: dict[str, pd.DataFrame], fact: pd.DataFrame) -> pd.DataFrame:
    """Summarise row counts and rule outcomes for the README.

    Args:
        dims: Mapping of dimension name to frame.
        fact: Fact frame.

    Returns:
        Two column frame with metric and value.

    Raises:
        KeyError: If a fact column required by a metric is missing.
    """
    rows: list[tuple[str, int]] = [
        ("fact_rows", len(fact)),
        ("fact_value_from_file", int((fact["origem_valor_total"] == "ARQUIVO").sum())),
        ("fact_value_recalculated",
         int((fact["origem_valor_total"] == "RECALCULADO").sum())),
        ("fact_value_divergent", int(fact["flag_divergencia_valor"].sum())),
        ("fact_result_cancelled", int(fact["flag_resultado_cancelado"].sum())),
        ("fact_item_comparable", int(fact["flag_item_comparavel"].sum())),
        ("fact_missing_item", int(fact["sk_item"].isna().sum())),
    ]
    rows.extend((name, len(frame)) for name, frame in dims.items())
    return pd.DataFrame(rows, columns=["metric", "value"])


def write_output(folder: Path, dims: dict[str, pd.DataFrame],
                 fact: pd.DataFrame, report: pd.DataFrame) -> None:
    """Write treated frames and the report to the output folder.

    Args:
        folder: Output folder, created when absent.
        dims: Mapping of dimension name to frame.
        fact: Fact frame.
        report: Metrics frame.

    Returns:
        None.

    Raises:
        OSError: If the folder cannot be written.
    """
    folder.mkdir(parents=True, exist_ok=True)
    fact.to_csv(folder / f"{FACT_TABLE}.csv", index=False)
    for name, frame in dims.items():
        frame.to_csv(folder / f"{name}.csv", index=False)
    report.to_csv(folder / "load_report.csv", index=False)
    LOGGER.info("output_folder=%s", folder.resolve())


# ---------------------------------------------------------------- load
def validate_fact(fact: pd.DataFrame) -> None:
    """Validate mandatory keys before the load.

    Args:
        fact: Fact frame.

    Returns:
        None.

    Raises:
        RequiredKeyError: If a mandatory key column holds null values.
    """
    for column in MANDATORY_FACT_KEYS:
        nulls = int(fact[column].isna().sum())
        if nulls:
            raise RequiredKeyError(f"fact holds {nulls} rows with null {column}")


def open_connection() -> psycopg2.extensions.connection:
    """Open a PostgreSQL connection using the project configuration.

    Returns:
        Open psycopg2 connection.

    Raises:
        EtlError: If credentials are missing or the server refuses the
            connection.
    """
    if not POSTGRES_CONFIG.get("user") or not POSTGRES_CONFIG.get("password"):
        raise EtlError(
            "POSTGRES_USER and POSTGRES_PASSWORD must be set in .env or in the environment"
        )
    try:
        return psycopg2.connect(**POSTGRES_CONFIG)
    except psycopg2.Error as exc:
        host = POSTGRES_CONFIG.get("host", "?")
        port = POSTGRES_CONFIG.get("port", "?")
        dbname = POSTGRES_CONFIG.get("dbname", "?")
        raise EtlError(
            f"could not connect to PostgreSQL at {host}:{port}/{dbname}: {exc}"
        ) from exc


def load_frame(conn: psycopg2.extensions.connection, cursor,
               table: str, frame: pd.DataFrame) -> int:
    """Copy a frame into a schema table.

    Args:
        conn: Open connection, used to render the statement.
        cursor: Open cursor.
        table: Target table, must be a known pipeline table.
        frame: Frame whose columns match the target table.

    Returns:
        Number of rows sent to the server.

    Raises:
        EtlError: If the table is not in the whitelist.
        psycopg2.Error: If the COPY fails.
    """
    if table not in KNOWN_TABLES:
        raise EtlError(f"refusing to load unknown table: {table}")

    buffer = io.StringIO()
    frame.to_csv(buffer, index=False, header=False, na_rep="", lineterminator="\n")
    buffer.seek(0)

    statement = pg_sql.SQL(
        "COPY {schema}.{table} ({columns}) FROM STDIN WITH (FORMAT csv, NULL '')"
    ).format(
        schema=pg_sql.Identifier(SCHEMA),
        table=pg_sql.Identifier(table),
        columns=pg_sql.SQL(", ").join(
            pg_sql.Identifier(column) for column in frame.columns),
    )
    cursor.copy_expert(statement.as_string(conn), buffer)
    return len(frame)


def resync_identity(cursor, table: str, column: str) -> None:
    """Move the identity sequence to the current maximum value.

    Args:
        cursor: Open cursor.
        table: Table name, without schema.
        column: Identity column name.

    Returns:
        None.

    Raises:
        psycopg2.Error: If the sequence cannot be resolved.
    """
    cursor.execute(
        pg_sql.SQL(
            "SELECT setval(pg_get_serial_sequence(%s, %s), "
            "COALESCE((SELECT max({column}) FROM {schema}.{table}), 1), true)"
        ).format(
            column=pg_sql.Identifier(column),
            schema=pg_sql.Identifier(SCHEMA),
            table=pg_sql.Identifier(table),
        ),
        (f"{SCHEMA}.{table}", column),
    )


def load_all(conn: psycopg2.extensions.connection, dims: dict[str, pd.DataFrame],
             fact: pd.DataFrame) -> dict[str, int]:
    """Truncate the schema and reload every table in dependency order.

    Args:
        conn: Open connection.
        dims: Mapping of dimension name to frame.
        fact: Fact frame.

    Returns:
        Mapping of table name to inserted row count.

    Raises:
        EtlError: If any step fails. The transaction is rolled back.
    """
    validate_fact(fact)
    counts: dict[str, int] = {}
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                pg_sql.SQL("TRUNCATE TABLE {tables} RESTART IDENTITY CASCADE").format(
                    tables=pg_sql.SQL(", ").join(
                        pg_sql.SQL("{}.{}").format(
                            pg_sql.Identifier(SCHEMA), pg_sql.Identifier(table))
                        for table in (*LOAD_ORDER, FACT_TABLE))))
            for name in LOAD_ORDER:
                counts[name] = load_frame(conn, cursor, name, dims[name])
                LOGGER.info("loaded table=%s rows=%s", name, counts[name])
            counts[FACT_TABLE] = load_frame(conn, cursor, FACT_TABLE, fact)
            LOGGER.info("loaded table=%s rows=%s", FACT_TABLE, counts[FACT_TABLE])
            for table, column in IDENTITY_COLUMNS.items():
                resync_identity(cursor, table, column)
            cursor.execute("ANALYZE")
        conn.commit()
    except psycopg2.Error as exc:
        conn.rollback()
        raise EtlError(f"load failed, transaction rolled back: {exc}") from exc
    except EtlError:
        conn.rollback()
        raise
    return counts


def log_evidence(cursor) -> dict[str, int]:
    """Count rows per table straight from the database.

    Args:
        cursor: Open cursor.

    Returns:
        Mapping of table name to row count.

    Raises:
        psycopg2.Error: If a table is missing.
    """
    counts: dict[str, int] = {}
    for table in (*LOAD_ORDER, FACT_TABLE):
        cursor.execute(
            pg_sql.SQL("SELECT count(*) FROM {}.{}").format(
                pg_sql.Identifier(SCHEMA), pg_sql.Identifier(table)))
        counts[table] = int(cursor.fetchone()[0])
    LOGGER.info("evidence=%s", counts)
    return counts


# ---------------------------------------------------------------- main
def configure_logging() -> None:
    """Configure structured logging for the pipeline run.

    Returns:
        None.

    Raises:
        None.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the pipeline.

    Args:
        argv: Command line arguments, defaults to sys.argv.

    Returns:
        Process exit code, 0 on success and 1 on failure.

    Raises:
        None. Errors are logged and converted into the exit code.
    """
    parser = argparse.ArgumentParser(description="PNCP ETL pipeline (M2S04)")
    parser.add_argument("--raw", default="data/raw",
                        help="folder with the raw CSV extracts")
    parser.add_argument("--output", default="output",
                        help="folder for the treated CSV files")
    parser.add_argument("--no-load", action="store_true",
                        help="run extraction and build without the database load")
    args = parser.parse_args(argv)

    configure_logging()

    try:
        raw = read_raw(Path(args.raw))
        resultados = clean_resultados(raw["resultados"])
        itens = clean_itens(raw["itens"])
        compras = clean_compras(raw["compras"])

        dims = build_dimensions(compras, itens, resultados)
        fact = build_fact(resultados, itens, dims)
        report = build_report(dims, fact)
        write_output(Path(args.output), dims, fact, report)

        if args.no_load:
            LOGGER.info("stage=load skipped by flag")
            return 0

        conn = open_connection()
        try:
            counts = load_all(conn, dims, fact)
            with conn.cursor() as cursor:
                log_evidence(cursor)
        finally:
            conn.close()
        LOGGER.info("stage=load finished tables=%s", len(counts))
        return 0
    except (EtlError, KeyError, OSError) as exc:
        LOGGER.error("pipeline failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
"""Unit and sample based tests for the PNCP ETL pipeline.

The pipeline file name starts with a digit, so it cannot be imported by name.
The module is resolved by path with importlib, which keeps the numbered file
convention without giving up pytest.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = PROJECT_ROOT / "data" / "samples"


def _load_module():
    """Load 02_etl_pncp.py by path.

    Returns:
        The imported module object.

    Raises:
        FileNotFoundError: If the pipeline script is missing from the root.
        ImportError: If the import spec cannot be built.
    """
    path = PROJECT_ROOT / "02_etl_pncp.py"
    if not path.exists():
        raise FileNotFoundError(f"pipeline script not found: {path}")
    spec = importlib.util.spec_from_file_location("etl_pncp", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot build import spec for {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("etl_pncp", module)
    spec.loader.exec_module(module)
    return module


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

etl = _load_module()


@pytest.fixture(scope="module")
def frames() -> dict[str, object]:
    """Clean the three sample extracts and build dimensions and fact.

    The fixture sits at module level on purpose: pytest 9 deprecates a
    class scoped fixture written as an instance method, and the warning
    becomes an error in pytest 10.

    Returns:
        Mapping with the cleaned frames, the dimensions and the fact.

    Raises:
        FileNotFoundError: If the sample folder or the pipeline is missing.
        KeyError: If a sample lost an expected column.
    """
    if not SAMPLE_DIR.exists():
        pytest.skip("data/samples not present, run 00_gerar_amostras.py first")
    raw = etl.read_raw(SAMPLE_DIR)
    resultados = etl.clean_resultados(raw["resultados"])
    itens = etl.clean_itens(raw["itens"])
    compras = etl.clean_compras(raw["compras"])
    dims = etl.build_dimensions(compras, itens, resultados)
    fact = etl.build_fact(resultados, itens, dims)
    return {
        "resultados": resultados,
        "itens": itens,
        "compras": compras,
        "dims": dims,
        "fact": fact,
    }


class TestParseNumber:
    """Number parser against the mixed formats observed in the extracts."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("R$ 3,00", 3.0),
            ("6.430.127,82", 6430127.82),
            ("250,782.10", 250782.10),
            ("2724.0", 2724.0),
            ("1.234", 1234.0),
            ("R$ 0,905", 0.905),
            ("0,097", 0.097),
            ("(1.000,00)", -1000.0),
            ("", None),
            ("-", None),
            ("n/a", None),
        ],
    )
    def test_mixed_formats(self, raw: str, expected: float | None) -> None:
        """Every observed number shape converts to the same numeric type."""
        assert etl.parse_number(raw) == expected


class TestParseDate:
    """Date parser against the seven formats observed in the extracts."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("2025-10-31", "2025-10-31"),
            ("2025/01/02", "2025-01-02"),
            ("20-02-2025", "2025-02-20"),
            ("02.01.2025", "2025-01-02"),
            ("10/03/2026 00:00", "2026-03-10"),
            ("20250226", "2025-02-26"),
            ("2025-10-31T00:00:00", "2025-10-31"),
            ("not a date", None),
            ("-", None),
        ],
    )
    def test_date_formats(self, raw: str, expected: str | None) -> None:
        """Valid dates parse, invalid input becomes None."""
        parsed = etl.parse_date(raw)
        assert (None if parsed is None else parsed.strftime("%Y-%m-%d")) == expected

    def test_day_first_is_assumed_for_slashes(self) -> None:
        """The profile confirmed DD/MM because only the first field exceeds 12."""
        parsed = etl.parse_date("25/12/2026")
        assert parsed is not None
        assert parsed.day == 25
        assert parsed.month == 12


class TestNormalizeDocument:
    """Document normaliser applied to supplier and body identifiers."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("51.593.855/0001-04", "51593855000104"),
            (" 04487255000181 ", "04487255000181"),
            ("123", None),
            ("-", None),
        ],
    )
    def test_masked_and_spaced(self, raw: str, expected: str | None) -> None:
        """Masks and spaces are removed, invalid lengths are rejected."""
        assert etl.normalize_document(raw) == expected


class TestLookups:
    """Controlled vocabularies for supplier size and measurement unit."""

    def test_supplier_size(self) -> None:
        """Size variants collapse into the four accepted values."""
        assert etl.normalize_size("n/a") == etl.UNKNOWN_TEXT
        assert etl.normalize_size("EPP") == "EPP"
        assert etl.normalize_size("Demais") == "DEMAIS"

    def test_measurement_unit(self) -> None:
        """Case and accent variants collapse into one spelling."""
        assert etl.normalize_unit("Unidade") == "UNIDADE"
        assert etl.normalize_unit("  UND ") == "UNIDADE"
        assert etl.normalize_unit("-") is None

    def test_text_and_sentinel(self) -> None:
        """Accent insensitive key and sentinel detection behave as documented."""
        assert etl.normalize_text("  Não Informado ") == "nao informado"
        assert etl.is_sentinel("N/A") is True
        assert etl.is_sentinel("Pregão") is False


class TestSamplesPipeline:
    """End to end build over the versioned sample of 20 rows per extract."""

    def test_samples_hold_twenty_records(self, frames: dict[str, object]) -> None:
        """The versioned samples keep exactly twenty data records each.

        Guards against a line based cut, which truncates a quoted field and
        breaks the parser before any rule runs.
        """
        for name in ("resultados", "itens", "compras"):
            frame = frames[name]
            assert isinstance(frame, pd.DataFrame), name
            assert len(frame) == 20, f"{name} sample has {len(frame)} records"

    def test_seven_dimensions_built(self, frames: dict[str, object]) -> None:
        """The build produces the seven dimensions of the model."""
        dims = frames["dims"]
        assert isinstance(dims, dict)
        assert set(dims) == {
            "dim_tempo", "dim_orgao", "dim_fornecedor", "dim_modalidade",
            "dim_localidade", "dim_item", "dim_compra",
        }
        for name, frame in dims.items():
            assert isinstance(frame, pd.DataFrame), name
            assert len(frame) > 0, f"{name} is empty"

    def test_surrogate_key_is_unique_and_starts_at_one(
            self, frames: dict[str, object]) -> None:
        """Every dimension carries a dense surrogate key."""
        dims = frames["dims"]
        assert isinstance(dims, dict)
        for name, key in etl.IDENTITY_COLUMNS.items():
            frame = dims[name]
            assert frame[key].is_unique, f"{key} is not unique in {name}"
            assert frame[key].min() == 1, f"{key} does not start at one"
            assert frame[key].max() == len(frame), f"{key} has gaps"

    def test_dim_tempo_has_no_gaps(self, frames: dict[str, object]) -> None:
        """The calendar dimension is contiguous between its endpoints."""
        tempo = frames["dims"]["dim_tempo"]
        assert tempo["data"].is_unique
        assert tempo["data"].is_monotonic_increasing
        first = pd.Timestamp(tempo["data"].min())
        last = pd.Timestamp(tempo["data"].max())
        expected_days = (last - first).days + 1
        assert len(tempo) == expected_days

    def test_fact_columns_and_mandatory_keys(
            self, frames: dict[str, object]) -> None:
        """The fact exposes the contract columns and no null mandatory key."""
        fact = frames["fact"]
        assert isinstance(fact, pd.DataFrame)
        expected = {
            "numero_controle_pncp", "numero_item", "sequencial_resultado",
            "sk_orgao", "sk_fornecedor", "sk_modalidade", "sk_localidade",
            "sk_item", "sk_compra", "sk_tempo", "valor_total_homologado",
            "origem_valor_total", "flag_divergencia_valor",
            "flag_resultado_cancelado", "flag_item_comparavel",
            "perfil_gasto", "faixa_valor",
        }
        assert expected.issubset(set(fact.columns))
        for column in etl.MANDATORY_FACT_KEYS:
            assert fact[column].isna().sum() == 0, f"null {column} in the fact"

    def test_value_origin_is_a_controlled_flag(
            self, frames: dict[str, object]) -> None:
        """The origin column only holds the two documented values."""
        fact = frames["fact"]
        assert isinstance(fact, pd.DataFrame)
        if fact.empty:
            pytest.skip("no fact rows survived the business rules in the sample")
        assert set(fact["origem_valor_total"].unique()) <= {"ARQUIVO", "RECALCULADO"}


class TestErrors:
    """Error contract of the pipeline."""

    def test_missing_extract_raises(self, tmp_path: Path) -> None:
        """Reading an empty folder fails with the pipeline error type."""
        with pytest.raises(etl.MissingSourceFileError):
            etl.read_raw(tmp_path)

    def test_missing_column_raises(self) -> None:
        """A raw frame without the expected columns is rejected."""
        broken = pd.DataFrame({"numero_controle_pncp": ["a"]})
        with pytest.raises(KeyError):
            etl.clean_compras(broken)

    def test_required_key_validation(self) -> None:
        """A fact frame with null mandatory key is refused before the load."""
        fact = pd.DataFrame({
            "sk_orgao": [1], "sk_fornecedor": [1],
            "sk_modalidade": [1], "sk_localidade": [pd.NA],
        })
        with pytest.raises(etl.RequiredKeyError):
            etl.validate_fact(fact)
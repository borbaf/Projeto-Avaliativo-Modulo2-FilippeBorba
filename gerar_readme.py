# -*- coding: utf-8 -*-
"""Generates the README.md of the PNCP pipeline project.

Writes the file in the repository root, ready to commit. Re-runnable: it
overwrites the existing README.md.

Every number in the document comes from a real execution, recorded in
docs/evidencias/run_etl.txt and docs/evidencias/contagens.txt.

Usage:
    python gerar_readme.py
"""
from __future__ import annotations

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
README_FILE = PROJECT_ROOT / "README.md"

# Markdown fence built at runtime, to keep literal backticks out of the source.
CRASE = chr(96)
CERCA = CRASE * 3


def bloco(linguagem: str, conteudo: str) -> str:
    """Build a Markdown code block.

    Args:
        linguagem: language identifier (text, bash, powershell, env).
        conteudo: block body without the fences.

    Returns:
        String with the opening and closing fences.
    """
    return f"{CERCA}{linguagem}\n{conteudo}\n{CERCA}\n"


HEADER = f"""# PNCP Procurement Analytics Pipeline — Module 2, Sprint 1

Dimensional model and ETL pipeline in Python and PostgreSQL over the federal
procurement data published on the PNCP portal (Portal Nacional de Contratações
Públicas).

**Student:** Filippe Borba
**Class:** Análise de Dados T6 — SENAI
**Repository:** [Projeto-Avaliativo-Modulo2-FilippeBorba](https://github.com/borbaf/Projeto-Avaliativo-Modulo2-FilippeBorba)
**Stack:** Python 3.14 · PostgreSQL 16 (Docker) · psycopg2 · pandas · pytest

**Language of the deliverables:** English, per the project standard. The course
statement is written in Portuguese; field names stay exactly as published by
the PNCP, so the dictionary keeps the source spelling.

---

## Table of contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Data source and technical contract](#data-source-and-technical-contract)
4. [Data dictionary](#data-dictionary)
5. [Cleansing and business rules](#cleansing-and-business-rules)
6. [Load and evidence](#load-and-evidence)
7. [How to run](#how-to-run)
8. [Tests](#tests)
9. [Known limitations](#known-limitations)
10. [Technical decisions](#technical-decisions)

---
"""

OVERVIEW = """
## Overview

This project builds the analytical structure that supports procurement
monitoring. The three PNCP extracts are read without modification, cleansed
with explicit rules, modelled as a star schema in the `controladoria` schema and
loaded in an idempotent way.

### Numbers of the project

| Metric | Value | Source |
|---|---|---|
| Extracts read | 15,896 resultados · 7,077 itens · 2,042 compras | `extract=` log lines |
| Fact rows loaded | 14,841 | `rule=fact_rows_after_rules` |
| Dimension rows | `dim_tempo` 1,704 · `dim_orgao` 1,020 · `dim_fornecedor` 10,093 · `dim_modalidade` 7 · `dim_localidade` 202 · `dim_item` 7,064 · `dim_compra` 2,042 | `vw_contagens` |
| Calendar window | 2023-05-03 to 2027-12-31, 1,704 days | `calendar_range=` |
| Automated tests | 37, all passing | `pytest` |
| Tables loaded | 8 (7 dimensions and 1 fact table) | `stage=load finished tables=8` |

---
"""

DIAGRAMA = """FONTE
PNCP open data extracts: compras.csv, itens.csv, resultados.csv
UTF-8 · comma separator · comma decimal · mixed date formats
        |
        v
EXTRACT  (read_raw)
Three frames read as text with keep_default_na=False, no file modified
15,896 resultados · 7,077 itens · 2,042 compras
        |
        v
CLEAN  (clean_resultados, clean_itens, clean_compras)
Typing, document normalisation, controlled vocabulary for unit and size,
date window enforcement
        |
        v
BUILD  (build_dimensions, build_fact)
Seven dimensions with surrogate keys and the fact table, business rules applied
        |
        v
LOAD  (load_all)
TRUNCATE ... RESTART IDENTITY then COPY into schema controladoria, idempotent
8 tables: 7 dimensions and 1 fact table
        |
        v
EVIDENCE  (03_views_evidencia.sql)
vw_contagens · vw_qualidade · vw_preco_referencia"""

ARVORE = """Projeto-Avaliativo-Modulo2-FilippeBorba/
├── 00_setup.ps1              # environment setup for Windows PowerShell
├── 00_setup.sh               # environment setup for Linux, macOS and Git Bash
├── 00_gerar_amostras.py      # builds the reduced samples kept in data/samples
├── 01_criar_banco.sql        # DDL: schema controladoria, 7 dimensions, fact table
├── 02_etl_pncp.py            # extract, clean, build and load pipeline
├── 03_views_evidencia.sql    # evidence views over the loaded model
├── config.py                 # paths and PostgreSQL settings read from .env
├── docker-compose.yml        # PostgreSQL 16 service published on port 5433
├── gerar_readme.py           # generates this README from the module constants
├── requirements.txt
├── .env.example              # credential template, no secret committed
├── .gitignore
├── README.md
├── data/
│   ├── raw/                  # full extracts, ignored by Git
│   └── samples/              # reduced samples, versioned
├── docs/
│   └── evidencias/           # first load log and table counts
├── output/                   # treated CSVs and load_report.csv, ignored by Git
└── tests/
    └── test_etl_pncp.py      # 37 unit and pipeline tests"""

ARCHITECTURE = f"""
## Architecture

The pipeline follows the Medallion idea in a single script with four explicit
stages, plus a separate SQL file for the evidence layer.

### Layer diagram

{bloco("text", DIAGRAMA)}

### Folder tree

{bloco("text", ARVORE)}

### Why the layout looks like this

- Numbered scripts at the root show the execution order without opening a file
- `01_criar_banco.sql` is mounted in `/docker-entrypoint-initdb.d`, so the schema
  is created on the first boot of the container and no manual step is required
- `03_views_evidencia.sql` stays outside the container entrypoint on purpose: the
  views can be re-applied after any change without recreating the database
- `config.py` centralises paths and the PostgreSQL settings, read from `.env`, so
  no credential lives in code
- `data/raw/` is ignored by Git because the extracts are inputs, not artifacts
- `data/samples/` is versioned to document structure, encoding and field formats
- `output/` is ignored by Git because it is a build product, reproducible from the
  pipeline in seconds
- `docs/evidencias/` is versioned because the statement asks for evidence of the
  first load

---
"""

CONTRACT = """
## Data source and technical contract

### Source files

| File | Rows | Columns | Feeds |
|---|---|---|---|
| `compras.csv` | 2,042 | 25 | `dim_orgao`, `dim_modalidade`, `dim_localidade`, `dim_compra` |
| `itens.csv` | 7,077 | 14 | `dim_item` |
| `resultados.csv` | 15,896 | 13 | `dim_fornecedor`, `fato_item_contratado` |

### Technical contract

| Property | Value | Handled by |
|---|---|---|
| Encoding | UTF-8 | `read_raw`, `encoding="utf-8"` |
| Separator | comma | `pd.read_csv` default |
| Missing markers | empty cell, `-`, `--`, `n/a`, `nao informado` | `is_sentinel` and `SENTINELS` |
| Numbers | comma decimal, mixed formats, `R$` prefix, parenthesis negative | `parse_number` |
| Dates | ISO with and without time, `dd/mm/yyyy`, `dd.mm.yyyy`, `yyyy/mm/dd`, `yyyymmdd` | `parse_date` and `DATE_FORMATS` |
| Documents | masked or plain, 11 or 14 digits accepted | `normalize_document` |

The raw files are never edited. `read_raw` opens them with `dtype=str` and
`keep_default_na=False`, so every value arrives as text and no implicit
conversion happens before the cleansing step.

---
"""

DICTIONARY = """
## Data dictionary

All seven dimensions start with an integer surrogate key assigned in
`build_dimensions`. Descriptive columns are text, the surrogate keys are
integers with identity, and the exact column lengths are declared in
`01_criar_banco.sql`.

### `dim_tempo` — 1,704 rows

| Column | Role |
|---|---|
| `sk_tempo` | Primary key, the date written as `yyyymmdd` |
| `data` | Calendar date |
| `ano`, `trimestre`, `mes` | Year, quarter and month as integers |
| `nome_mes` | Month name |
| `ano_mes` | Year and month as `yyyy-mm` |
| `semana_iso` | ISO week number |
| `dia_semana` | Day of week, 1 for Monday |

### `dim_orgao` — 1,020 rows

| Column | Role |
|---|---|
| `sk_orgao` | Primary key |
| `cnpj_orgao` | 14 digit document of the body, natural key |
| `razao_social` | Official name of the body |
| `nome_unidade` | Unit name, `NAO INFORMADO` when empty |
| `poder_id`, `esfera_id` | Power and sphere codes from the source |

### `dim_fornecedor` — 10,093 rows

| Column | Role |
|---|---|
| `sk_fornecedor` | Primary key |
| `ni_fornecedor` | 11 or 14 digit document, natural key |
| `tipo_pessoa` | `PJ`, `PF` or `PE` |
| `nome_fornecedor` | Supplier name, `NAO INFORMADO` when empty |
| `porte` | `ME`, `EPP`, `DEMAIS` or `NAO INFORMADO` |

### `dim_modalidade` — 7 rows

| Column | Role |
|---|---|
| `sk_modalidade` | Primary key |
| `modalidade_id` | Modality code, natural key |
| `modalidade_nome` | Modality name |

### `dim_localidade` — 202 rows

| Column | Role |
|---|---|
| `sk_localidade` | Primary key |
| `cod_ibge` | Municipality code, natural key |
| `municipio`, `uf_sigla`, `uf_nome` | Place attributes |
| `regiao` | Region derived from the state code |

### `dim_item` — 7,064 rows

| Column | Role |
|---|---|
| `sk_item` | Primary key |
| `numero_controle_pncp`, `numero_item` | Composite natural key |
| `descricao` | Item description |
| `material_ou_servico` | `MATERIAL` or `SERVICO` |
| `categoria_item` | Item category |
| `unidade_medida` | Normalised measurement unit |
| `criterio_julgamento` | Judgement criterion |
| `sigiloso` | Boolean flag |
| `situacao_item` | Item status, `NAO INFORMADO` when empty |

### `dim_compra` — 2,042 rows

| Column | Role |
|---|---|
| `sk_compra` | Primary key |
| `numero_controle_pncp` | Contract control number, natural key |
| `ano_compra`, `sequencial_compra`, `numero_compra` | Procurement identifiers |
| `processo`, `objeto_compra` | Process number and object |
| `srp`, `situacao_compra`, `modo_disputa` | Register price flag, status, dispute mode |
| `data_publicacao`, `data_abertura_proposta`, `data_encerramento_proposta` | Dates, null when outside the calendar window |
| `valor_total_estimado`, `valor_total_homologado` | Estimated and awarded amounts |
| `sk_orgao` | Foreign key to `dim_orgao`, nullable |
| `sk_modalidade` | Foreign key to `dim_modalidade`, nullable |
| `sk_localidade` | Foreign key to `dim_localidade`, nullable |

### `fato_item_contratado` — 14,841 rows

| Column | Type | Null | Role |
|---|---|---|---|
| `id_fato` | bigint | NO | Identity primary key |
| `numero_controle_pncp` | varchar | NO | Contract control number |
| `numero_item` | integer | NO | Item number inside the contract |
| `sequencial_resultado` | integer | NO | Result sequence |
| `sk_orgao` | integer | NO | Foreign key to `dim_orgao` |
| `sk_fornecedor` | integer | NO | Foreign key to `dim_fornecedor` |
| `sk_modalidade` | integer | NO | Foreign key to `dim_modalidade` |
| `sk_localidade` | integer | NO | Foreign key to `dim_localidade` |
| `sk_item` | integer | YES | Foreign key to `dim_item` |
| `sk_compra` | integer | YES | Foreign key to `dim_compra` |
| `sk_tempo` | integer | YES | Foreign key to `dim_tempo`, the result date as `yyyymmdd` |
| `quantidade_homologada` | numeric | YES | Awarded quantity |
| `valor_unitario_homologado` | numeric | YES | Awarded unit price |
| `valor_total_homologado` | numeric | YES | Awarded total, file value or recalculated |
| `quantidade_estimada` | numeric | YES | Estimated quantity, carried from `itens` |
| `valor_unitario_estimado` | numeric | YES | Estimated unit price |
| `valor_total_estimado` | numeric | YES | Estimated total |
| `desvio_absoluto` | numeric | YES | File total minus computed total |
| `desvio_percentual` | numeric | YES | Deviation over the computed total, in percent |
| `origem_valor_total` | varchar | NO | `ARQUIVO` or `RECALCULADO` |
| `flag_divergencia_valor` | boolean | NO | Deviation above one percent |
| `flag_resultado_cancelado` | boolean | NO | Cancellation date present |
| `flag_item_comparavel` | boolean | NO | Item comparable under the business rule |
| `perfil_gasto` | varchar | YES | `SERVICO`, `MATERIAL` or `NAO CLASSIFICADO` |
| `faixa_valor` | varchar | YES | Value band |

### Evidence views

| View | Grain |
|---|---|
| `vw_contagens` | One row per table with the row count |
| `vw_qualidade` | Quality indicators over the fact table |
| `vw_preco_referencia` | Reference price per item for comparison |

---
"""

RULES = """
## Cleansing and business rules

Every count below comes from the log of the load run, stored in
`docs/evidencias/run_etl.txt`.

### Rule outcomes

| Rule | Log key | Rows | Effect |
|---|---|---|---|
| Quantity carrying a currency symbol | `rule=quantity_with_currency` | 2,561 | Parsed by `parse_number`, which strips the `R$` prefix before converting |
| Item number outside the accepted range, resultados | `rule=item_number_quarantine` | 13 | `numero_item` cleared to null; the row is later dropped by the mandatory key rule |
| Item number outside the accepted range, itens | `rule=item_quarantine_itens` | 13 | `numero_item` cleared to null; excluded from `dim_item` and from the item lookup |
| Date outside the operational window | `rule=date_out_of_window` | 99 | `data_encerramento_proposta` cleared; the column reaches 9999-12-31 in the raw file |
| Valid result | `rule=valid_result` | 15,693 | Positive total, result date, item number and result sequence all present |
| Missing mandatory key | `rule=missing_mandatory_key` | 852 | Dropped before load: 503 with null `sk_orgao`, 362 with null `sk_fornecedor`, 13 with both |
| Fact rows after rules | `rule=fact_rows_after_rules` | 14,841 | Rows written to `fato_item_contratado` |

### Value rules

| Metric | Value | Meaning |
|---|---|---|
| `fact_value_from_file` | 14,814 | Total taken from `valor_total_homologado` |
| `fact_value_recalculated` | 27 | Total computed as quantity times unit price, when the file total was zero |
| `fact_value_divergent` | 137 | Difference above one percent between file total and computed total |
| `fact_result_cancelled` | 58 | Cancellation date present; row kept and flagged |
| `fact_item_comparable` | 14,774 | Positive quantity and unit price, unit and description present, not cancelled |
| `fact_missing_item` | 0 | Every fact row matched a row in `dim_item` |

### Data quality notes

- The item lookup used by the fact merge excludes rows with a null item number,
  which is what allows `validate="many_to_one"` to hold
- `dim_tempo` is built from the dates that survive the window, so the calendar has
  no gaps and its surrogate key stays the date as an integer
- `dim_compra` keeps rows whose body document failed validation, with a null
  `sk_orgao`; 77 rows are in that situation

---
"""

LOAD = """
## Load and evidence

The load runs inside a single transaction: `TRUNCATE ... RESTART IDENTITY
CASCADE` over the eight tables, `COPY` for each table in dependency order,
sequence resynchronisation for the identity columns, then `ANALYZE`. Any failure
rolls the whole transaction back, so the database never stays half loaded.

### Row counts after the load

| Table | Rows |
|---|---|
| `dim_compra` | 2,042 |
| `dim_fornecedor` | 10,093 |
| `dim_item` | 7,064 |
| `dim_localidade` | 202 |
| `dim_modalidade` | 7 |
| `dim_orgao` | 1,020 |
| `dim_tempo` | 1,704 |
| `fato_item_contratado` | 14,841 |

### Evidence files

| File | Content |
|---|---|
| `docs/evidencias/run_etl.txt` | Full log of the load run, from extract to `stage=load finished` |
| `docs/evidencias/contagens.txt` | Output of `SELECT * FROM controladoria.vw_contagens` |

### Idempotency

The pipeline was executed twice in a row. Both runs produced the same eight row
counts, which shows that a second execution does not duplicate data. The integrity
check on the fact table returns zero rows without a matching `dim_compra`, which
shows the surrogate keys survive the reload.

---
"""

HOW_TO_RUN = f"""
## How to run

### Prerequisites

- Python 3.14
- Docker Desktop, or a local PostgreSQL 16
- Git

### Automated setup

{bloco("powershell", "powershell -ExecutionPolicy Bypass -File ./00_setup.ps1")}

On Linux, macOS or Git Bash:

{bloco("bash", "bash 00_setup.sh")}

### Manual steps

**1. Start the database.** The DDL in `01_criar_banco.sql` is mounted in the
container entrypoint and runs on the first boot, when the data volume is empty.

{bloco("bash", "docker compose up -d\ndocker compose ps")}

Expected: `pncp_postgres` up and healthy, port 5433 published.

**2. Create the environment file.** Copy `.env.example` to `.env` and fill
`POSTGRES_PASSWORD`. The `.env` file is ignored by Git.

**3. Create the virtual environment and install the dependencies.**

{bloco("powershell", "python -m venv .venv\n./.venv/Scripts/Activate.ps1\npip install -r requirements.txt")}

**4. Build the treated files without touching the database.**

{bloco("bash", "python ./02_etl_pncp.py --raw ./data/raw --output ./output --no-load")}

Expected: `stage=load skipped by flag` and `output/load_report.csv` written.

**5. Run the pipeline with the database load.**

{bloco("bash", "python ./02_etl_pncp.py --raw ./data/raw --output ./output")}

Expected: `loaded table=fato_item_contratado rows=14841` and
`stage=load finished tables=8`.

**6. Apply the evidence views.**

{bloco("bash", "docker cp ./03_views_evidencia.sql pncp_postgres:/tmp/03_views_evidencia.sql\ndocker exec -i pncp_postgres psql -U postgres -d pncp_controladoria -v ON_ERROR_STOP=1 -f /tmp/03_views_evidencia.sql")}

**7. Check the counts.**

{bloco("bash", "docker exec -it pncp_postgres psql -U postgres -d pncp_controladoria -c 'SELECT * FROM controladoria.vw_contagens;'")}

**8. Run the tests.**

{bloco("bash", "python -m pytest tests/ -v")}

Expected: `37 passed`.

### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `POSTGRES_PASSWORD must be set in .env` | `.env` missing or empty | Copy `.env.example` and fill the password |
| `invalid input syntax for type integer` | A surrogate key column written as float | Confirm the casts in `build_dimensions` and `build_fact` are present |
| `Merge keys are not unique in right dataset` | Duplicated item key in the lookup | Check the `rule=item_key_duplicated` line in the log |
| `port is already allocated` | Another container holds the port | Change `POSTGRES_PORT` in `.env` |

---
"""

TESTS = f"""
## Tests

The suite has 37 tests, all passing, and runs without a database connection: it
executes the pipeline over the reduced samples in `data/samples`.

| Class | Tests | What it validates |
|---|---|---|
| `TestParseNumber` | 11 | Mixed numeric formats, currency prefix, parenthesis negative, sentinels |
| `TestParseDate` | 10 | Nine date formats, day first assumption on slashes |
| `TestNormalizeDocument` | 4 | Masked and spaced documents, invalid length |
| `TestLookups` | 3 | Supplier size, measurement unit, text and sentinel helpers |
| `TestSamplesPipeline` | 6 | Sample size, seven dimensions built, surrogate key uniqueness, calendar continuity, fact columns and mandatory keys, controlled value origin |
| `TestErrors` | 3 | Missing extract, missing column, mandatory key validation |

{bloco("bash", "python -m pytest tests/ -v")}

Expected output:

{bloco("text", "37 passed")}

---
"""

LIMITATIONS = """
## Known limitations

1. **Sentinel dates in the source.** `data_encerramento_proposta` reaches
   9999-12-31 and also carries 2035-12-31. The pipeline clears any date outside
   2000-01-01 to 2027-12-31 and counts it in the log: 99 rows in this extract.
2. **Rows without a mandatory key.** 852 of the 15,693 valid results were dropped
   because at least one mandatory key was null: 503 in `sk_orgao`, 362 in
   `sk_fornecedor`, 13 with both.
3. **Compras without a body link.** 77 rows of `dim_compra` have a null
   `sk_orgao`, because the body document did not pass the 14 digit validation.
   That is why `dim_compra.sk_orgao` is nullable.
4. **Value divergence.** 137 fact rows differ by more than one percent between the
   total informed in the file and the total computed from quantity times unit
   price. Both values are kept, with the deviation columns and the flag.
5. **Cancelled results.** 58 rows carry a cancellation date. They stay in the fact
   table with `flag_resultado_cancelado`, so any analysis can filter them out.
6. **Quarantined item numbers.** 13 item numbers fell outside the accepted range
   and were cleared. Those rows cannot be joined to `dim_item`; in this load the
   fact table ended with zero rows without an item match.
7. **Calendar upper bound is a constant.** The window ends at 2027-12-31. A future
   extract with legitimate dates beyond that needs `CALENDAR_END` revisited.
8. **Tests run on samples.** The 37 tests use the reduced samples and do not
   exercise the full extracts, so anomalies that only exist in the full volume are
   not covered by the suite. The sentinel date is the concrete example: it was
   caught by the pipeline log, not by a test.

---
"""

DECISIONS = """
## Technical decisions

### Surrogate keys in every dimension

Business keys in the PNCP change shape: documents arrive masked, units come with
several spellings, item numbers are reused. Surrogate keys keep the foreign keys
stable and make the fact table independent of those variations.

### `COPY` instead of row by row `INSERT`

The load builds a CSV buffer in memory and sends it with `COPY ... FROM STDIN`.
It is the fastest path into PostgreSQL and it keeps the number of round trips at
one per table.

### `TRUNCATE ... RESTART IDENTITY` for idempotency

Every execution rebuilds the schema content from zero. Re-running the pipeline
does not duplicate rows, the surrogate keys start at one again, and the identity
sequences are resynchronised with `setval` after the load.

### Nullable surrogate keys in `dim_compra`

A procurement whose body document fails validation still carries useful
information. Keeping the row with a null `sk_orgao` preserves that information
instead of discarding the whole record, and the constraint stays honest.

### Calendar window as a named constant

The window lives in `CALENDAR_START` and `CALENDAR_END`. The rule is explicit,
the discard is logged with column name, count, minimum and maximum, and the
calendar never stretches to the year 9999.

### Log lines shaped as key equals value

`rule=`, `dimension=`, `loaded table=` and `calendar_range=` are machine
readable. The README and the evidence files are written from those lines, which
removes the temptation to type a number from memory.

### Settings in `config.py`, secrets in `.env`

`config.py` loads `.env` into the process environment with `os.environ.setdefault`,
so a value already exported by the shell or by a runner keeps priority. No
password is written in code, and `.env` is ignored by Git.

### Tests without a database

The suite runs over the reduced samples, so it is fast and needs no container.
The database behaviour is covered by the load evidence instead, with the log and
the `vw_contagens` output versioned in `docs/evidencias/`.

---

## Author

**Filippe Borba**
Engenheiro e Consultor de Transformação Logística
Análise de Dados T6 — SENAI

## License

Academic project developed for the Module 2 assessment of the Data Analysis
course at SENAI.
"""

SECOES = [
    HEADER,
    OVERVIEW,
    ARCHITECTURE,
    CONTRACT,
    DICTIONARY,
    RULES,
    LOAD,
    HOW_TO_RUN,
    TESTS,
    LIMITATIONS,
    DECISIONS,
]


def gerar_readme(destino: Path = README_FILE) -> Path:
    """Write the README.md from the sections defined in this module.

    Args:
        destino: path of the file to write.

    Returns:
        The path of the generated file.

    Raises:
        OSError: if the file cannot be written.
    """
    conteudo = "".join(SECOES)
    destino.write_text(conteudo, encoding="utf-8")
    return destino


def main() -> None:
    """Run the generation and report the result."""
    caminho = gerar_readme()
    texto = caminho.read_text(encoding="utf-8")
    print(f"README generated: {caminho}")
    print(f"Lines: {texto.count(chr(10)) + 1}")
    print(f"Level 2 sections: {texto.count(chr(10) + '## ')}")
    print(f"Characters: {len(texto)}")


if __name__ == "__main__":
    main()
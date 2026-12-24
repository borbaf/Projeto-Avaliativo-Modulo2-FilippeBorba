# Creates the local environment and installs the pinned dependencies.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'

if (-not (Test-Path -LiteralPath '.\.venv')) {
    python -m venv .venv
}
. .\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r .\requirements.txt
python -c "import pandas, numpy, psycopg2; print(pandas.__version__, numpy.__version__, psycopg2.__version__)"
$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath $PSScriptRoot
try {
    $bundledPython = Join-Path $PSScriptRoot '.python/cpython-3.11.16-windows-x86_64-none/python.exe'
    $sitePackages = Join-Path $PSScriptRoot '.venv/Lib/site-packages'
    if ((Test-Path -LiteralPath $bundledPython) -and
        (Test-Path -LiteralPath (Join-Path $sitePackages 'prefect'))) {
        $previousPythonPath = $env:PYTHONPATH
        try {
            $env:PYTHONPATH = $sitePackages
            & $bundledPython sparkasse_flow.py --start-server
        } finally {
            $env:PYTHONPATH = $previousPythonPath
        }
    } else {
        uv run python sparkasse_flow.py --start-server
    }
    exit $LASTEXITCODE
} finally {
    Pop-Location
}

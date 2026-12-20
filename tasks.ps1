<#
.SYNOPSIS
    Project task runner (Makefile replacement for Windows).
.EXAMPLE
    .\tasks.ps1 install   # create .venv and install the project + dev tools
    .\tasks.ps1 up        # start redis, redpanda, postgres
    .\tasks.ps1 down      # stop them
    .\tasks.ps1 run       # run the API on http://127.0.0.1:8000 (override with $env:API_PORT)
    .\tasks.ps1 test      # run pytest
    .\tasks.ps1 lint      # ruff check + ruff format --check + mypy
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('install', 'up', 'down', 'run', 'test', 'lint')]
    [string]$Task
)

$ErrorActionPreference = 'Stop'
Set-Location -Path $PSScriptRoot
$Py = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
$ApiPort = if ($env:API_PORT) { $env:API_PORT } else { '8000' }

function Invoke-Step {
    param([string]$Exe, [string[]]$Arguments)
    Write-Host ">> $Exe $($Arguments -join ' ')" -ForegroundColor Cyan
    # Windows PowerShell 5.1 turns a native tool's stderr (e.g. docker progress output)
    # into errors; judge success by exit code only.
    $ErrorActionPreference = 'Continue'
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Command failed with exit code $LASTEXITCODE" }
}

function Assert-Venv {
    if (-not (Test-Path $Py)) { throw "No .venv found. Run: .\tasks.ps1 install" }
}

switch ($Task) {
    'install' {
        if (-not (Test-Path $Py)) {
            # Prefer 3.12; fall back to 3.13 if 3.12 isn't installed.
            $installed = (& py -0) -join ' '
            $version = if ($installed -match '3\.12') { '3.12' } else { '3.13' }
            Invoke-Step 'py' @("-$version", '-m', 'venv', '.venv')
        }
        Invoke-Step $Py @('-m', 'pip', 'install', '--upgrade', 'pip')
        Invoke-Step $Py @('-m', 'pip', 'install', '-e', '.[dev]')
        if (-not (Test-Path '.env')) { Copy-Item '.env.example' '.env'; Write-Host 'Created .env from .env.example' }
    }
    'up'   { Invoke-Step 'docker' @('compose', 'up', '-d', '--wait') }
    'down' { Invoke-Step 'docker' @('compose', 'down') }
    'run' {
        Assert-Venv
        Invoke-Step $Py @('-m', 'uvicorn', 'interfaces.api.app:create_app', '--factory',
            '--app-dir', 'src', '--host', '127.0.0.1', '--port', $ApiPort, '--reload')
    }
    'test' { Assert-Venv; Invoke-Step $Py @('-m', 'pytest') }
    'lint' {
        Assert-Venv
        Invoke-Step $Py @('-m', 'ruff', 'check', '.')
        Invoke-Step $Py @('-m', 'ruff', 'format', '--check', '.')
        Invoke-Step $Py @('-m', 'mypy')
    }
}

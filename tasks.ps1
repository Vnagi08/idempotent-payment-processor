<#
.SYNOPSIS
    Project task runner (Makefile replacement for Windows).
.EXAMPLE
    .\tasks.ps1 install       # create .venv and install the project + dev tools
    .\tasks.ps1 up            # build the image, start the full stack, wait until healthy
    .\tasks.ps1 down          # stop the stack
    .\tasks.ps1 logs worker   # follow logs of one service (or all, if omitted)
    .\tasks.ps1 run           # run the API on the host, http://127.0.0.1:8000 (override with $env:API_PORT)
    .\tasks.ps1 worker        # run the worker on the host
    .\tasks.ps1 migrate       # apply DB migrations (alembic upgrade head) using DATABASE_URL
    .\tasks.ps1 test          # run pytest
    .\tasks.ps1 lint          # ruff check + ruff format --check + mypy
    .\tasks.ps1 simulate      # 10,000 webhooks, ~30% duplicates, against the running stack
    .\tasks.ps1 simulate --events 2000 --concurrency 32   # extra args go to the script
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('install', 'up', 'down', 'logs', 'run', 'worker', 'migrate', 'test', 'lint', 'simulate')]
    [string]$Task,

    [Parameter(Position = 1)]
    [string]$Service,

    # Everything after the task (and $Service) - e.g. options for `simulate`.
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Extra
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
    'up'   { Invoke-Step 'docker' @('compose', 'up', '-d', '--build', '--wait') }
    'down' { Invoke-Step 'docker' @('compose', 'down') }
    'logs' {
        $logArgs = @('compose', 'logs', '-f', '--tail', '100')
        if ($Service) { $logArgs += $Service }
        Invoke-Step 'docker' $logArgs
    }
    'run' {
        Assert-Venv
        Invoke-Step $Py @('-m', 'uvicorn', 'interfaces.api.app:serve', '--factory', '--no-access-log',
            '--app-dir', 'src', '--host', '127.0.0.1', '--port', $ApiPort, '--reload')
    }
    'worker' { Assert-Venv; Invoke-Step $Py @('-m', 'interfaces.worker') }
    'migrate' { Assert-Venv; Invoke-Step $Py @('-m', 'alembic', 'upgrade', 'head') }
    'test' { Assert-Venv; Invoke-Step $Py @('-m', 'pytest') }
    'simulate' {
        Assert-Venv
        # `simulate --events 10` binds "--events" to $Service: put it back in front.
        $simArgs = @('scripts\simulate_duplicates.py')
        if ($Service) { $simArgs += $Service }
        if ($Extra) { $simArgs += $Extra }
        Invoke-Step $Py $simArgs
    }
    'lint' {
        Assert-Venv
        Invoke-Step $Py @('-m', 'ruff', 'check', '.')
        Invoke-Step $Py @('-m', 'ruff', 'format', '--check', '.')
        Invoke-Step $Py @('-m', 'mypy')
    }
}

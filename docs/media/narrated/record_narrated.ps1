<#
.SYNOPSIS
    Build the narrated demo video from docs/media/demo_script.md, all automatic:
    terminal footage (VHS) from the running stack, HTML cards (Playwright), offline
    voice-over (piper), captions burned in (ffmpeg).
.EXAMPLE
    .\tasks.ps1 up
    .\docs\media\narrated\record_narrated.ps1              # everything (~6 min)
    .\docs\media\narrated\record_narrated.ps1 -SkipFootage # re-assemble only (script edits)
    .\docs\media\narrated\record_narrated.ps1 -Tapes n5_simulate  # one scene (+ cards)
.NOTES
    Outputs: docs/media/demo_narrated.mp4 (1920x1080, H.264 + AAC) and demo_narrated.srt.
    Work files: docs/media/.build/narrated/ (git-ignored).
    The tapes run REAL commands: Postgres is stopped for ~10 s, the workers are scaled to
    3 for the 10,000-event simulation and back to 1, and the full test suite runs.
#>
param(
    [string[]]$Tapes = @('n3_burst', 'n4_recovery', 'n5_simulate', 'n6_tests'),
    [switch]$SkipFootage
)

$ErrorActionPreference = 'Stop'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
Set-Location $Root
$Network = 'payment-events_default'
$Playwright = 'mcr.microsoft.com/playwright/python:v1.49.0-noble'

function Invoke-Docker {
    param([string[]]$Arguments)
    Write-Host ">> docker $($Arguments -join ' ')" -ForegroundColor Cyan
    $ErrorActionPreference = 'Continue'      # docker writes progress to stderr
    & docker @Arguments
    if ($LASTEXITCODE -ne 0) { throw "docker failed with exit code $LASTEXITCODE" }
}

function Set-Workers([int]$Count) {
    # From the host, not from inside a container: compose must resolve the bind-mount
    # paths (prometheus.yml) the same way it did at `up`, or it recreates services.
    Invoke-Docker @('compose', 'up', '-d', '--no-recreate', '--scale', "worker=$Count", 'worker')
    # Wait for the consumer group itself, not a guessed sleep: N members, each with partitions.
    $deadline = (Get-Date).AddSeconds(120)
    while ($true) {
        $group = docker compose exec -T redpanda rpk group describe payment-workers 2>$null
        $members = ($group | Select-String '^MEMBERS\s+(\d+)').Matches.Groups[1].Value
        $owners = @($group | Select-String '^payment-events\s' | ForEach-Object { ($_ -split '\s+')[-1] } |
                Sort-Object -Unique).Count
        if ($members -eq "$Count" -and $owners -eq [math]::Min($Count, 3)) { break }
        if ((Get-Date) -gt $deadline) { throw "consumer group never settled on $Count worker(s)" }
        Start-Sleep 3
    }
    Write-Host "consumer group: $members member(s), partitions spread over $owners" -ForegroundColor Green
}

try { Invoke-RestMethod 'http://127.0.0.1:8000/health' | Out-Null }
catch { throw 'The stack is not running: .\tasks.ps1 up' }

New-Item -ItemType Directory -Force 'docs\media\.build\narrated\cards' | Out-Null
$mount = @('-v', '/var/run/docker.sock:/var/run/docker.sock', '-v', "${Root}:/repo", '-w', '/repo')
Invoke-Docker @('build', '-q', '-t', 'pe-vhs:dev', '-f', 'docs/media/vhs/Dockerfile', '.')
Invoke-Docker @('build', '-q', '-t', 'pe-narrate:dev', 'docs/media/narrated')

function Invoke-Tape([string]$Name) {
    Invoke-Docker (@('run', '--rm', '--network', $Network) + $mount + @('pe-vhs:dev', "docs/media/tapes/narrated/$Name.tape"))
}

if (-not $SkipFootage) {
    foreach ($tape in $Tapes) {
        if ($tape -ne 'n5_simulate') { Invoke-Tape $tape; continue }
        Set-Workers 3
        try {
            Invoke-Tape 'n5_simulate'
            # Cards right after the run, so the Prometheus graphs show its traffic.
            Invoke-Docker @('run', '--rm', '--network', $Network, '-v', "${Root}:/repo", '-w', '/repo',
                $Playwright, 'bash', '-c',
                'pip install -q --break-system-packages playwright==1.49.0 && python docs/media/narrated/cards.py docs/media/.build/narrated/cards')
        }
        finally { Set-Workers 1 }
    }
}

Invoke-Docker (@('run', '--rm') + $mount + @('--entrypoint', '/opt/tts/bin/python', 'pe-narrate:dev',
        'docs/media/narrated/build.py'))

foreach ($f in 'docs\media\demo_narrated.mp4', 'docs\media\demo_narrated.srt') {
    Write-Host ("{0,-36} {1,7:N2} MB" -f $f, ((Get-Item $f).Length / 1MB))
}
if ((Get-Item 'docs\media\demo_narrated.mp4').Length -ge 25MB) { throw 'demo_narrated.mp4 is 25 MB or larger.' }

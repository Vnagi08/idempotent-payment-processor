<#
.SYNOPSIS
    Regenerate the demo media from the running stack: terminal recordings (VHS),
    the joined demo video, and screenshots (Playwright). No manual recording.
.EXAMPLE
    .\tasks.ps1 up
    .\docs\media\record.ps1                         # everything
    .\docs\media\record.ps1 -Tapes duplicate_burst  # one tape
    .\docs\media\record.ps1 -SkipTapes              # screenshots only
.NOTES
    Outputs: docs/media/demo.gif, demo.mp4, prometheus-*.png, stats.png.
    Segments go to docs/media/.build/ (git-ignored). Each output must stay under 10 MB.
    The tapes run REAL commands: failure_recovery stops Postgres for ~10 s.
#>
param(
    [string[]]$Tapes = @('duplicate_burst', 'failure_recovery', 'simulate', 'tests'),
    [switch]$SkipTapes,
    [switch]$SkipScreenshots
)

$ErrorActionPreference = 'Stop'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $Root
$Network = 'payment-events_default'          # compose project "payment-events"
$Image = 'pe-vhs:dev'
$Playwright = 'mcr.microsoft.com/playwright/python:v1.49.0-noble'
$Background = '0x1e1e2e'                     # Catppuccin Mocha, the tapes' theme

function Invoke-Docker {
    param([string[]]$Arguments)
    Write-Host ">> docker $($Arguments -join ' ')" -ForegroundColor Cyan
    $ErrorActionPreference = 'Continue'      # docker writes progress to stderr
    & docker @Arguments
    if ($LASTEXITCODE -ne 0) { throw "docker failed with exit code $LASTEXITCODE" }
}

try { Invoke-RestMethod 'http://127.0.0.1:8000/health' | Out-Null }
catch { throw 'The stack is not running: .\tasks.ps1 up' }

New-Item -ItemType Directory -Force 'docs\media\.build' | Out-Null
$mount = @('-v', '/var/run/docker.sock:/var/run/docker.sock', '-v', "${Root}:/repo", '-w', '/repo')

if (-not $SkipTapes) {
    Invoke-Docker (@('build', '-q', '-t', $Image, '-f', 'docs/media/vhs/Dockerfile', '.'))
    foreach ($tape in $Tapes) {
        Invoke-Docker (@('run', '--rm', '--network', $Network) + $mount + @($Image, "docs/media/tapes/$tape.tape"))
    }

    # Join the segments: pad each to 1280x720 on the theme background, then concatenate.
    $segments = Get-ChildItem 'docs\media\.build\*.mp4' | Sort-Object Name
    $inputs = @(); $filters = ''; $labels = ''
    for ($i = 0; $i -lt $segments.Count; $i++) {
        $inputs += @('-i', "docs/media/.build/$($segments[$i].Name)")
        $filters += "[${i}:v]pad=1280:720:0:0:color=$Background,setsar=1,fps=24[v$i];"
        $labels += "[v$i]"
    }
    $filter = "$filters${labels}concat=n=$($segments.Count):v=1:a=0[out]"
    Invoke-Docker (@('run', '--rm') + $mount + @('--entrypoint', 'ffmpeg', $Image, '-v', 'error', '-y') +
        $inputs + @('-filter_complex', $filter, '-map', '[out]', '-c:v', 'libx264', '-crf', '28',
            '-preset', 'slow', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', 'docs/media/demo.mp4'))
}

if (-not $SkipScreenshots) {
    # The image has the browsers; the Python package (same version) is installed per run.
    Invoke-Docker (@('run', '--rm', '--network', $Network, '-v', "${Root}:/repo", '-w', '/repo',
            $Playwright, 'bash', '-c',
            'pip install -q --break-system-packages playwright==1.49.0 && python docs/media/capture_screenshots.py docs/media'))
}

$tooBig = $false
Get-ChildItem 'docs\media' -File | Where-Object { $_.Extension -in '.gif', '.mp4', '.png' } | ForEach-Object {
    $mb = [math]::Round($_.Length / 1MB, 2)
    Write-Host ("{0,-40} {1,6} MB" -f $_.Name, $mb)
    if ($_.Length -ge 10MB) { $tooBig = $true }
}
if ($tooBig) { throw 'A media file is 10 MB or larger.' }

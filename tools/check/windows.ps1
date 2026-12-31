#Requires -Version 7.3
[CmdletBinding()]
param(
    [switch]$Offline,
    [switch]$Fresh,
    [string]$HybridLab,
    [string]$ArtifactDirectory
)
$ErrorActionPreference = 'Stop'
if (!$IsWindows) { throw 'Use tools/check/check.sh on Linux' }
$repository = (Resolve-Path "$PSScriptRoot/../..").Path
$previousTarget = $env:CARGO_TARGET_DIR
$previousOffline = $env:CARGO_NET_OFFLINE
$previousLab = $env:FRANZFER_LAB
$previousHybrid = $env:FRANZFER_E2E_S3

function Invoke-FranzferCargo {
    & cargo @args
    if ($LASTEXITCODE -ne 0) { throw "cargo $args failed ($LASTEXITCODE)" }
}
function Test-FranzferProgram([string]$Target, [string]$Template) {
    $exe = Join-Path $Target 'debug\franzfer.exe'
    $reported = & $exe --version
    if ($LASTEXITCODE -ne 0 -or $reported -notmatch '^franzfer \d+\.\d+\.\d+') { throw "Unexpected version from $exe" }
    Write-Output $reported
    $sample = Join-Path $Target 'ci-check.local.toml'
    $config = (Get-Content -LiteralPath $Template -Raw -Encoding utf8).Replace('/srv/franzfer', $Target.Replace('\','/'))
    Set-Content -LiteralPath $sample -Value $config -Encoding utf8
    & $exe --config $sample check-config
    if ($LASTEXITCODE -ne 0) { throw 'Windows configuration validation failed' }
}
Push-Location -LiteralPath $repository
try {
    . "$repository/tools/dev.ps1"
    if ($Offline) { $env:CARGO_NET_OFFLINE='true' }
    if ($Fresh) {
        # Keep previous evidence, including artifacts of a failed CI run.
        $env:CARGO_TARGET_DIR = Join-Path $repository ('target\ci-' + [guid]::NewGuid().ToString('N'))
    }
    foreach ($tool in 'rustc','cargo','cmake','perl') { Get-Command $tool -CommandType Application | Select-Object Name,Source }
    rustc --version --verbose
    if ($LASTEXITCODE) {throw 'Rust toolchain unavailable'}
    cmake --version
    if ($LASTEXITCODE) {throw 'CMake unavailable'}
    Write-Output "CMake generator: $env:CMAKE_GENERATOR"
    $target = (Invoke-FranzferCargo metadata --locked --format-version 1 --no-deps | ConvertFrom-Json).target_directory
    Write-Output "Cargo target: $target"
    Invoke-FranzferCargo fmt --all '--' --check
    foreach($features in @('--no-default-features','--all-features')) {
        Invoke-FranzferCargo clippy --workspace --locked --all-targets $features '--' -D warnings
        Invoke-FranzferCargo test --workspace --locked $features
        Invoke-FranzferCargo build -p franzfer-agent --locked $features
        Test-FranzferProgram $target "$repository/deploy/examples/franzfer.toml"
        if ($ArtifactDirectory) {
            $flavor = if ($features -eq '--all-features') { 's3' } else { 'kafka' }
            & "$repository/deploy/windows/package.ps1" -Binary (Join-Path $target 'debug\franzfer.exe') -Destination (Join-Path $ArtifactDirectory "franzfer-$flavor")
        }
    }
    $without=Invoke-FranzferCargo tree -p franzfer-agent --locked --no-default-features -e normal
    $with=Invoke-FranzferCargo tree -p franzfer-agent --locked --features s3 -e normal
    if (($without -match 'aws-sdk-s3') -or !($with -match 'aws-sdk-s3')) { throw 'Unexpected S3 dependency graph' }
    if ($HybridLab) {
        $env:FRANZFER_LAB = (Resolve-Path -LiteralPath $HybridLab).Path
        $env:FRANZFER_E2E_S3='1'
        $run = Invoke-FranzferCargo test --locked -p franzfer-agent --features s3 --test kafka_e2e '--' --ignored --test-threads=1 --nocapture
        Write-Output $run
        if (!($run -match 'test result: ok\. 1 passed; 0 failed')) {throw 'No successful hybrid E2E run'}
    }
} finally {
    $env:CARGO_TARGET_DIR = $previousTarget
    $env:CARGO_NET_OFFLINE = $previousOffline
    $env:FRANZFER_LAB = $previousLab
    $env:FRANZFER_E2E_S3 = $previousHybrid
    Pop-Location
}

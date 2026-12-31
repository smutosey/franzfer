#Requires -Version 7.3
$ErrorActionPreference = 'Stop'
. ./tools/dev.ps1
cargo build --locked --release --no-default-features --features valkey-tls -p franzfer-agent
if ($LASTEXITCODE) { throw 'Windows release build failed' }
$binary = './target/release/franzfer.exe'
$reported = & $binary --version
if ($LASTEXITCODE -or $reported -cnotmatch '^franzfer (\S+).*\bs3=off\b') { throw 'Expected a Kafka-only Franzfer binary' }
$tag = "v$($Matches[1])"
if ($env:GITHUB_REF_TYPE -eq 'tag' -and $env:GITHUB_REF_NAME -cne $tag) { throw "Expected tag $tag" }

$sample = Join-Path $env:RUNNER_TEMP 'valkey.local.toml'
$config = Get-Content -LiteralPath 'deploy/examples/franzfer.toml' -Raw
$tls = @('journal_backend = "valkey"', 'valkey_address = "tls://journal.example:6380"', 'valkey_ca = "/srv/franzfer/certs/ca.pem"')
($tls + $config -join "`n").Replace('/srv/franzfer', $env:RUNNER_TEMP.Replace('\','/')) |
    Set-Content -LiteralPath $sample -Encoding utf8NoBOM
& $binary --config $sample check-config --json
if ($LASTEXITCODE) { throw 'Release binary rejected the Valkey TLS configuration' }

if (!(Get-Command dumpbin.exe -ErrorAction SilentlyContinue)) {
    $dumpbin = & $vswhere -latest -products '*' -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -find 'VC\Tools\MSVC\**\bin\Hostx64\x64\dumpbin.exe' |
        Select-Object -First 1
    if (!$dumpbin) { throw 'MSVC dumpbin.exe not found' }
    Add-FranzferToolPath (Split-Path -Parent $dumpbin)
}
$out = Join-Path $env:RUNNER_TEMP 'package'
./deploy/windows/package.ps1 -Binary $binary -Destination $out
& "$out/franzfer.exe" --config "$out/franzfer.toml.example" check-config --json
if ($LASTEXITCODE) { throw 'Packaged Windows example rejected' }
foreach ($line in Get-Content -LiteralPath "$out/SHA256SUMS") {
    $hash, $name = $line -split '  ', 2
    if ((Get-FileHash -LiteralPath "$out/$name" -Algorithm SHA256).Hash -ne $hash) { throw "Checksum mismatch for $name" }
}

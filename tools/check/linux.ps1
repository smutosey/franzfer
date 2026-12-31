param([string]$Command = 'cargo test --workspace --locked --no-default-features', [string]$Lab)
$ErrorActionPreference='Stop'
$root=(Resolve-Path "$PSScriptRoot/../..").Path
$mounts=@()
foreach ($item in @('Cargo.toml','Cargo.lock','rust-toolchain.toml','crates','protocol','tests','deploy','tools','benchmarks')) {
    $mounts+=@('--mount',"type=bind,source=$root\$item,target=/work/$item,readonly")
}
if ($Lab) {
    if($Lab -notmatch '^[a-z0-9-]+$'){throw 'Invalid lab name'}
    $network = (Get-Content -LiteralPath "$root/.local/lab/$Lab/linux.json" -Raw | ConvertFrom-Json).bucket
    if ($network -cne "franzfer-lab-$Lab") { throw 'Unexpected lab network' }
    $mounts+=@('--network',$network,'--mount',"type=bind,source=$root\.local\lab\$Lab,target=/work/.local/lab/$Lab,readonly",'-e',"FRANZFER_LAB=/work/.local/lab/$Lab/linux.json")
}
$build = $env:FRANZFER_BUILD_VOLUME ?? 'franzfer-build'
$registry = $env:FRANZFER_REGISTRY_VOLUME ?? 'franzfer-registry'
foreach ($volume in @($build, $registry)) {
    if ($volume -notmatch '^[a-z0-9][a-z0-9_.-]+$') { throw 'Expected a named Docker volume' }
}
docker run --rm @mounts -v "$($build):/build" -v "$($registry):/usr/local/cargo/registry" franzfer-dev:local bash -ec $Command
exit $LASTEXITCODE

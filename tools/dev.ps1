# Dot-source this file. Changes apply only to the current process.
$root = Split-Path $PSScriptRoot -Parent
function Add-FranzferToolPath([string]$Directory) {
    if ((Test-Path -LiteralPath $Directory -PathType Container) -and ($env:Path -split ';')[0] -ne $Directory) {
        $parts = @($env:Path -split ';' | Where-Object { $_ -ne $Directory })
        $env:Path = (@($Directory) + $parts) -join ';'
    }
}
if (Test-Path -LiteralPath "$root\.local\cargo\bin\cargo.exe") {
    $env:RUSTUP_HOME = "$root\.local\rustup"
    $env:CARGO_HOME = "$root\.local\cargo"
    Add-FranzferToolPath "$env:CARGO_HOME\bin"
    $channelLine = Select-String -Path "$root\rust-toolchain.toml" -Pattern '^channel\s*=\s*"([^"]+)"'
    if (!$channelLine) { throw 'No pinned Rust version in rust-toolchain.toml' }
    $channel = $channelLine.Matches[0].Groups[1].Value
    $stable = Join-Path $env:RUSTUP_HOME 'toolchains\stable-x86_64-pc-windows-msvc\bin\rustc.exe'
    $env:RUSTUP_TOOLCHAIN = "$channel-x86_64-pc-windows-msvc"
    if ((Test-Path -LiteralPath $stable) -and (& $stable -V).StartsWith("rustc $channel ")) {
        $env:RUSTUP_TOOLCHAIN = 'stable-x86_64-pc-windows-msvc'
    }
}
if (Test-Path -LiteralPath "$root\.local\perl\perl\bin\perl.exe") {
    Add-FranzferToolPath "$root\.local\perl\perl\bin"
}
if (!$env:CARGO_BUILD_JOBS) { $env:CARGO_BUILD_JOBS = '4' }

$vswhere = Join-Path ([Environment]::GetFolderPath('ProgramFilesX86')) 'Microsoft Visual Studio\Installer\vswhere.exe'
if (Test-Path -LiteralPath $vswhere) {
    $installation = & $vswhere -latest -products '*' -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -format json | ConvertFrom-Json
    if ($installation) {
        $vs = @($installation)[0]
        if (!(Get-Command cmake.exe -ErrorAction SilentlyContinue)) {
            Add-FranzferToolPath (Join-Path $vs.installationPath 'Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin')
        }
        # cmake-rs can otherwise request VS 2022 on a host with only VS 2019.
        if (!$env:CMAKE_GENERATOR) {
            switch (([version]$vs.installationVersion).Major) {
                16 { $env:CMAKE_GENERATOR = 'Visual Studio 16 2019' }
                17 { $env:CMAKE_GENERATOR = 'Visual Studio 17 2022' }
                18 { $env:CMAKE_GENERATOR = 'Visual Studio 18 2026' }
            }
        }
    }
}

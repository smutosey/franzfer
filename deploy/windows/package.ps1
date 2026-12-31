#Requires -Version 7.3
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Binary,
    [Parameter(Mandatory)][string]$Destination,
    [string[]]$RuntimeDll = @()
)
$ErrorActionPreference = 'Stop'
$Dumpbin = (Get-Command dumpbin.exe -CommandType Application | Select-Object -First 1).Source
$Program = Get-Item -LiteralPath $Binary
if ($Program.PSIsContainer -or $Program.Name -ne 'franzfer.exe') { throw 'Expected franzfer.exe' }
if (Test-Path -LiteralPath $Destination) { throw 'Provide a new destination' }
$Images = @($Program)
foreach ($File in $RuntimeDll) {
    $Dll = Get-Item -LiteralPath $File
    if ($Dll.PSIsContainer -or $Dll.Extension -ne '.dll') { throw 'RuntimeDll requires a DLL file' }
    if ($Dll.Name -in $Images.Name) { throw "Duplicate runtime file: $($Dll.Name)" }
    $Images += $Dll
}
# Reject invalid images before creating the destination.
$Libraries = foreach ($Image in $Images) {
    $Stream = $Image.OpenRead()
    try {
        $Reader = [System.Reflection.PortableExecutable.PEReader]::new($Stream)
        try {
            $Headers = $Reader.PEHeaders
            if ($Image.Extension -eq '.exe') { $Machine = $Headers.CoffHeader.Machine }
            if ($Headers.CoffHeader.Machine -ne $Machine -or
                ($Image.Extension -eq '.dll' -and !$Headers.IsDll) -or
                ($Image.Extension -eq '.exe' -and !$Headers.IsExe)) {
                throw "Unexpected Windows image type or architecture: $Image"
            }
        } finally { $Reader.Dispose() }
    } finally { $Stream.Dispose() }
    $Listing = & $Dumpbin /nologo /dependents $Image.FullName
    if ($LASTEXITCODE) {throw "Cannot inspect $Image"}
    $Image.Name
    $Listing | Where-Object {$_ -match '^\s+.+\.dll\s*$'} |
        ForEach-Object { $_.Trim() } | Sort-Object -Unique | ForEach-Object { "    $_" }
}
$Folder = New-Item -ItemType Directory -Path $Destination
foreach ($Source in $Images + @(Get-Item -LiteralPath "$PSScriptRoot/install.ps1","$PSScriptRoot/README.md","$PSScriptRoot/franzfer.toml.example")) {
    [IO.File]::Copy($Source.FullName, (Join-Path $Folder.FullName $Source.Name), $false)
}
Set-Content -LiteralPath (Join-Path $Folder.FullName 'dependencies.txt') -Value $Libraries -Encoding utf8
$Files = Get-ChildItem -LiteralPath $Folder.FullName -File
$Checksums = foreach ($File in $Files) {
    '{0}  {1}' -f (Get-FileHash -LiteralPath $File.FullName -Algorithm SHA256).Hash,$File.Name
}
Set-Content -LiteralPath (Join-Path $Folder.FullName 'SHA256SUMS') -Value $Checksums -Encoding utf8NoBOM
Write-Output $Folder.FullName

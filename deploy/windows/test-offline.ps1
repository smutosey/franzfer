#Requires -Version 7.3
[CmdletBinding()]
param(
    [string]$Binary = "$PSScriptRoot/../../target/debug/franzfer.exe",
    [string]$Harness,
    [string]$Dll = "$env:SystemRoot/System32/VCRUNTIME140.dll"
)
$ErrorActionPreference = 'Stop'
if (!$IsWindows) { throw 'Run this test on Windows' }
$Identity = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if ($Identity.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Use an unelevated PowerShell session'
}
$Binary = (Resolve-Path -LiteralPath $Binary).Path
if ($Harness) { $Harness = (Resolve-Path -LiteralPath $Harness).Path }
$Package = Join-Path $PSScriptRoot 'package.ps1'
$Passed = [Collections.Generic.List[string]]::new()
function Assert-FranzferCheck([bool]$Ok, [string]$Check) {
    if (!$Ok) { throw "Failed: $Check" }
    $Passed.Add($Check)
}
function Assert-FranzferRefusal([scriptblock]$Action, [string]$Expected) {
    try { $null = & $Action }
    catch {
        if ($_.Exception.Message -notlike "*$Expected*") { throw }
        $Passed.Add("rejected $Expected")
        return
    }
    throw "Expected error: $Expected"
}
$Root = Join-Path $PSScriptRoot ("Проверка службы " + [guid]::NewGuid().ToString('N'))
$null = New-Item -ItemType Directory -Path $Root
try {
    $Destination = Join-Path $Root 'Program Files'
    $DllName = 'Модуль проверки.dll'
    $TestDll = Join-Path $Root $DllName
    Copy-Item -LiteralPath $Dll -Destination $TestDll
    $Fake = Join-Path $Root 'fake.dll'
    Copy-Item -LiteralPath $Binary -Destination $Fake
    $Build = @{Binary=$Binary; Destination=$Destination}
    Assert-FranzferRefusal { & $Package @Build -RuntimeDll "$PSScriptRoot/README.md" } 'requires a DLL'
    Assert-FranzferRefusal { & $Package @Build -RuntimeDll $Fake } 'Unexpected Windows image'
    Assert-FranzferRefusal { & $Package @Build -RuntimeDll @($TestDll,$TestDll) } 'Duplicate runtime file'
    Assert-FranzferCheck (!(Test-Path -LiteralPath $Destination)) 'no partial package on invalid image'
    $Folder = & $Package @Build -RuntimeDll $TestDll
    Assert-FranzferRefusal { & $Package @Build } 'new destination'
    $Sums = @{}
    foreach ($Line in Get-Content -LiteralPath "$Folder/SHA256SUMS") {
        $Hash,$Name = $Line -split '  ',2
        $Sums.Add($Name, $Hash)
        if ($Hash -cne (Get-FileHash -LiteralPath (Join-Path $Folder $Name)).Hash) { throw "Bad SHA-256: $Name" }
    }
    Assert-FranzferCheck ($Sums.Count -eq 6 -and $Sums.ContainsKey('franzfer.toml.example') -and $Sums.ContainsKey($DllName) -and
        $Sums['franzfer.exe'] -eq (Get-FileHash -LiteralPath $Binary).Hash) 'all SHA-256 values including Unicode DLL'
    $Imports = @(Get-Content -LiteralPath "$Folder/dependencies.txt")
    $Boundary = $Imports.IndexOf($DllName)
    if ($Boundary -lt 2) { throw 'Missing direct imports' }
    $Direct = @($Imports[1..($Boundary-1)] | ForEach-Object { $_.Trim() })
    Assert-FranzferCheck ($Direct.Count -eq @($Direct | Sort-Object -Unique).Count) 'distinct direct imports'
    $Exe = Join-Path $Folder 'franzfer.exe'
    $Version = & $Exe --version
    Assert-FranzferCheck ($LASTEXITCODE -eq 0 -and $Version -match '^franzfer ') 'packaged EXE version'
    $Template = Get-Content -LiteralPath "$PSScriptRoot/../examples/franzfer.toml" -Raw
    $Config = Join-Path $Root 'service config.toml'
    $Template.Replace('/srv/franzfer', $Root.Replace('\','/')) | Set-Content -LiteralPath $Config
    $Check = & $Exe --config $Config check-config
    Assert-FranzferCheck ($LASTEXITCODE -eq 0 -and $Check -eq 'configuration OK') 'offline config validation'
    $State = Join-Path $Root 'state'
    $Exchange = Join-Path $Root 'exchange'
    $Certs = Join-Path $Root 'certs'
    $null = New-Item -ItemType Directory -Path $State,$Exchange,$Certs
    $Files = foreach ($File in 'ca.pem','gateway.pem','gateway.key') {
        (New-Item -ItemType File -Path (Join-Path $Certs $File)).FullName
    }
    $Install = Join-Path $Folder 'install.ps1'
    $Options = @{Config=$Config; State=$State; Exchange=$Exchange; ReadFiles=$Files
                 RuntimeDll=(Join-Path $Folder $DllName); WhatIf=$true; PassThru=$true}
    Assert-FranzferRefusal { & $Install @Options } 'Initialize the storage'
    $Journal = Join-Path $State 'journal.sqlite'
    Set-Content -LiteralPath $Journal -Value 'not a journal'
    Assert-FranzferRefusal { & $Install @Options } 'Invalid SQLite header'
    # Header-only fixture: validates installer preflight, never passed to Franzfer.
    [IO.File]::WriteAllBytes($Journal, [Text.Encoding]::ASCII.GetBytes("SQLite format 3`0"))
    $Before = (Get-FileHash -LiteralPath $Journal).Hash
    $Link = Join-Path $Root 'state-junction'
    $null = New-Item -ItemType Junction -Path $Link -Target $State
    try {
        Assert-FranzferRefusal { & $Install @Options -State $Link } 'Reparse point'
    } finally { [IO.Directory]::Delete($Link) }
    Assert-FranzferRefusal { & $Install @Options -Exchange $State } 'Overlapping directories'
    Assert-FranzferRefusal { & $Install @Options -ReadFiles $Journal } 'Writable tree contains'
    Assert-FranzferRefusal { & $Install @Options -RuntimeDll $TestDll } 'Select packaged DLLs'
    $Ambiguous = Join-Path $Root 'config%TEMP%.toml'
    Copy-Item -LiteralPath $Config -Destination $Ambiguous
    Assert-FranzferRefusal { & $Install @Options -Config $Ambiguous } 'unambiguous local path'
    Push-Location -LiteralPath $Exchange
    try {
        $Plan = & $Install @Options
    } finally { Pop-Location }
    $Expected = '"{0}" --config "{1}" service' -f $Exe,$Config
    Assert-FranzferCheck ($Plan.ImagePath -ceq $Expected -and $Plan.Account -ceq 'NT SERVICE\Franzfer') 'quoted SCM command and account'
    Assert-FranzferCheck ($Plan.ReadExecute.Count -eq 2 -and $Options.RuntimeDll -in $Plan.ReadExecute -and
        $Plan.Read.Count -eq 4 -and $Plan.Modify.Count -eq 2) 'ACL plan for EXE, DLL, configuration and working folders'
    Assert-FranzferCheck ($Before -eq (Get-FileHash -LiteralPath $Journal).Hash) 'WhatIf preserved journal fixture'
    $Tests = @()
    if ($Harness) {
        $Tests = @(& $Harness --exact windows::tests::scm_state_contract windows::tests::reject_relative_config_before_connecting_to_scm control::tests::offline_drain_rejects_stale_or_foreign_requests_and_never_replays kafka::tests::only_durable_coordinator_wait_can_be_deferred_on_stop)
        Assert-FranzferCheck ($LASTEXITCODE -eq 0 -and ($Tests -join ' ') -match '4 passed; 0 failed') 'four prebuilt offline Windows and drain tests'
    }
    [ordered]@{
        version=$Version; powershell=$PSVersionTable.PSVersion.ToString(); elevated=$false
        installed=$false; mode='WhatIf'; imagePath=$Plan.ImagePath.Replace($Root,'<trial>')
        sha256=$Sums; directImports=$Direct; checks=$Passed
        harnessSha256=if ($Harness) { (Get-FileHash -LiteralPath $Harness).Hash }
        tests=@($Tests | Where-Object { $_ -like 'test *' })
    } | ConvertTo-Json -Depth 4
} finally {
    $Actual = (Resolve-Path -LiteralPath $Root).Path
    if ([IO.Path]::GetDirectoryName($Actual) -ne $PSScriptRoot -or $Actual -ne $Root) {
        throw 'Unexpected scratch directory'
    }
    Remove-Item -LiteralPath $Actual -Recurse -Force
}

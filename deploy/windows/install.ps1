#Requires -Version 7.3
[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)][string]$Config,
    [Parameter(Mandatory)][string]$State,
    [Parameter(Mandatory)][string]$Exchange,
    [Parameter(Mandatory)][string[]]$ReadFiles,
    [string]$Binary = (Join-Path $PSScriptRoot 'franzfer.exe'),
    [string[]]$RuntimeDll = @(),
    [switch]$PassThru
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandArgumentPassing = 'Standard'
if (!$IsWindows) { throw 'Windows SCM is required' }
function Resolve-FranzferPath([string]$Name,[bool]$Directory) {
    $Item = Get-Item -LiteralPath $Name -Force
    if ($Item.PSProvider.Name -ne 'FileSystem' -or $Item.PSIsContainer -ne $Directory) { throw "Unexpected path type: $Name" }
    if ($Item.FullName -match '[%"]' -or $Item.FullName.StartsWith('\\')) { throw 'Use an unambiguous local path' }
    if ([IO.DriveInfo]::new([IO.Path]::GetPathRoot($Item.FullName)).DriveType -eq 'Network') {
        throw 'Use a local drive visible to the service'
    }
    $Node = $Item
    while ($null -ne $Node) {
        if ($Node.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Reparse point: $Node" }
        $Node = if ($Node.PSIsContainer) { $Node.Parent } else { $Node.Directory }
    }
    if ($Directory -and ($Item.FullName -eq $Item.Root.FullName)) { throw 'Use a dedicated directory' }
    $Item.FullName
}
$Exe = Resolve-FranzferPath $Binary $false
if ([IO.Path]::GetFileName($Exe) -ne 'franzfer.exe') { throw 'Expected franzfer.exe' }
$Programs = @($Exe)
foreach ($File in $RuntimeDll) {
    $Dll = Resolve-FranzferPath $File $false
    if ([IO.Path]::GetExtension($Dll) -ne '.dll' -or
        [IO.Path]::GetDirectoryName($Dll) -ne [IO.Path]::GetDirectoryName($Exe)) {
        throw 'Select packaged DLLs next to franzfer.exe'
    }
    $Programs += $Dll
}
$Settings = Resolve-FranzferPath $Config $false
$Writable = @((Resolve-FranzferPath $State $true), (Resolve-FranzferPath $Exchange $true))
if ([IO.Path]::GetPathRoot($Writable[0]) -ne [IO.Path]::GetPathRoot($Writable[1])) {
    throw 'State and exchange must share a volume'
}
$ReadOnlyFiles = @($Settings) + @($ReadFiles | ForEach-Object {Resolve-FranzferPath $_ $false})
foreach ($Directory in $Writable) {
    $Prefix = $Directory.TrimEnd('\') + '\'
    foreach ($File in $Programs + $ReadOnlyFiles) {
        if ($File.StartsWith($Prefix,[StringComparison]::OrdinalIgnoreCase)) { throw 'Writable tree contains program or configuration' }
    }
}
foreach ($Index in 0,1) {
    $Other = $Writable[1-$Index].TrimEnd('\') + '\'
    if ($Other.StartsWith($Writable[$Index].TrimEnd('\') + '\',[StringComparison]::OrdinalIgnoreCase)) { throw 'Overlapping directories' }
}
$Journal = Join-Path $Writable[0] 'journal.sqlite'
if (!(Test-Path -LiteralPath $Journal -PathType Leaf)) {
    throw 'Initialize the storage explicitly before registration'
}
$Journal = Resolve-FranzferPath $Journal $false
$Stream = [IO.File]::OpenRead($Journal)
try {
    $Header = [byte[]]::new(16)
    if ($Stream.Read($Header,0,16) -ne 16 -or [Text.Encoding]::ASCII.GetString($Header) -cne "SQLite format 3`0") {
        throw 'Invalid SQLite header. Verify the journal before registration.'
    }
} finally { $Stream.Dispose() }
if (Get-Service -Name Franzfer -ErrorAction SilentlyContinue) { throw 'Franzfer already exists. Stop the service and update binaries in place.' }
$Account = 'NT SERVICE\Franzfer'
$Command = '"{0}" --config "{1}" service' -f $Exe,$Settings
if ($PassThru) {
    [pscustomobject]@{
        Name = 'Franzfer'; Account = $Account; ImagePath = $Command
        Read = $ReadOnlyFiles; ReadExecute = $Programs; Modify = $Writable
    }
}
if (!$PSCmdlet.ShouldProcess($Command, 'Register Franzfer and grant access to specified paths')) { return }
$Sc = Join-Path $env:SystemRoot 'System32\sc.exe'
$Acl = Join-Path $env:SystemRoot 'System32\icacls.exe'
& $Exe --config $Settings check-config
if ($LASTEXITCODE) {throw 'Configuration check failed'}
& $Sc create Franzfer 'binPath=' $Command 'obj=' $Account 'start=' 'disabled'
if ($LASTEXITCODE) {throw 'Service registration failed'}
# Configure access before enabling autostart. A partial failure leaves a disabled service.
foreach ($File in $ReadOnlyFiles) {
    & $Acl $File '/grant:r' ("{0}:R" -f $Account)
    if ($LASTEXITCODE) {throw "Cannot grant service read access: $File"}
}
foreach ($Directory in $Writable) {
    & $Acl $Directory '/grant:r' ("{0}:(OI)(CI)M" -f $Account)
    if ($LASTEXITCODE) {throw "Cannot grant service modify access: $Directory"}
}
foreach ($File in $Programs) {
    & $Acl $File '/grant:r' ("{0}:RX" -f $Account)
    if ($LASTEXITCODE) {throw "Cannot grant program access: $File"}
}
& $Sc config Franzfer 'start=' 'delayed-auto'
if ($LASTEXITCODE) {throw 'Cannot enable delayed automatic start'}
Write-Output 'Registered Franzfer. Check effective ACLs, then run Start-Service -Name Franzfer.'

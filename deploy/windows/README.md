# Franzfer as a Windows Service

The client is launched in the console via `franzfer.exe --config C:\Franzfer\franzfer.toml run`. The `service` command serves as the entry point for the Service Control Manager (SCM). The service name is `Franzfer`, one service handles one route. Support for auto-start and stop requires separate verification on the target Windows VM prior to operation.

## Try the package

Verify the ZIP against a trusted SHA-256 manifest and extract it to a protected location. The x64 build imports `VCRUNTIME140.dll`. Ensure the x64 Visual C++ runtime is installed on the target machine. See `dependencies.txt` for direct imports. From the extracted directory, run the following in PowerShell 7.3 or later. These commands do not start a service or contact a broker.

```powershell
foreach ($line in Get-Content -LiteralPath .\SHA256SUMS) {
    $expected, $file = $line -split '  ', 2
    if ((Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash -ne $expected) { throw "Checksum mismatch for $file" }
}
.\franzfer.exe --version
.\franzfer.exe --config .\franzfer.toml.example check-config --json
```

Copy `franzfer.toml.example` to a protected location such as `C:\Franzfer\franzfer.toml`. This is a receiver with SQLite FULL. Replace the example paths, broker, certificates and route identifiers before use. The example uses D: for both working directories. A single local C: volume is also fine. Keep the two directories separate from the executable and keys. Match `receipts = false` on the sender, which will retain its spool. For existing routes keep the original receipt policy and configuration.

Configure downstream pickup to leave `.franzfer.lock` in place. It is an ownership marker. A zero-byte payload is valid, so use the file name to distinguish it from the marker.

Before opening a journal from an earlier build, stop the owner and back up the complete configuration, journal and working files. Diagnostics can upgrade SQLite schemas 1–4 to 5. Restore the complete backup with its matching binary for rollback.

## Packaging

The Kafka 0.1.0 package includes the `valkey-tls` client feature. SQLite FULL remains the default. A Valkey journal requires a separately managed server. The bundled Windows service installer requires an initialized SQLite journal.

To reproduce the Kafka build from the repository root, use PowerShell 7.3+ with MSVC build tools, CMake, Perl and `dumpbin.exe` on PATH. The destination directory must be new.

```powershell
cargo build --locked --release --no-default-features --features valkey-tls -p franzfer-agent
if ($LASTEXITCODE) { throw 'Kafka release build failed' }
./deploy/windows/package.ps1 -Binary ./target/release/franzfer.exe -Destination ./.local/franzfer-windows
```

The script checks the PE type and matches the DLL architecture to the program. For each file, `dumpbin.exe /dependents` provides a list of direct dependencies. Names in `dependencies.txt` are grouped by file, and case-insensitive duplicates are excluded. File `SHA256SUMS` is saved in UTF-8 without BOM. If necessary, supplement the package with compatible DLLs via `-RuntimeDll` or install the corresponding runtime in the test environment. Check transitive dependencies on a clean VM without SDK. The script does not perform signing, publisher trust verification, or installation.

Check from the repository root without privilege escalation, Kafka, and service registration is performed by the command `./deploy/windows/test-offline.ps1 -Binary ./target/debug/franzfer.exe`. dumpbin.exe must be in PATH and a local test DLL of appropriate architecture is required. The default uses a copy of VCRUNTIME140.dll from System32. See `docs/validation/tasks/R6.5.md` in the source archive.

## Installation on test VM

1. Place the bundle in a directory protected from user writes. Specify in TOML absolute paths to the state store, exchange directory, certificates, and private key.
2. Create **separate** state and exchange directories on the same local volume and restrict access to keys. The spool lives under the state directory. Verify configuration via `check-config`. Perform `init` only for new storage and after selecting initial positions. Preserve the existing journal and spool during updates. The installer checks for the presence and header of `journal.sqlite`. Verify journal integrity and ownership separately.
3. Pass the same paths to the installer as in TOML under administrator privileges. The variables below are an example for a dedicated VM. First, run the action with `-WhatIf`.

```powershell
$install = @{
    Config = 'C:\Franzfer\franzfer.toml'
    State = 'D:\Franzfer\state'
    Exchange = 'D:\Franzfer\exchange'
    ReadFiles = @('C:\Franzfer\ca.pem','C:\Franzfer\agent.pem','C:\Franzfer\agent.key')
}
& 'C:\Program Files\Franzfer\install.ps1' @install -WhatIf -PassThru
& 'C:\Program Files\Franzfer\install.ps1' @install
Start-Service -Name Franzfer
Get-Service -Name Franzfer
Stop-Service -Name Franzfer
```

Parameter `-PassThru` shows the calculated ImagePath, account, and permission list. For additional DLLs, pass installer `-RuntimeDll` with a list of file paths alongside the installed franzfer.exe. Manually verify the plan paths against the TOML. In mode `-WhatIf`, the installer does not launch the program and does not modify ACLs. Perform `check-config` separately before registration.

The script registers the service initially disabled. After configuring access rights, it enables deferred automatic startup. The first startup is performed separately after checking permissions. If ACL configuration is interrupted, verify the actual service state and permissions before starting it. It is not possible to configure shared directories containing third-party data as a working directory. When updating, stop the service, update the trusted binary and required DLLs, verify permissions, and restart the service with the existing journal.

| Resource | Permissions for virtual account `NT SERVICE\Franzfer` |
|---|---|
| Binary and explicitly passed DLLs | Reading and execution |
| Configuration, CA, certificates, keys | Reading |
| Working directory and exchange directory | Change with inheritance for files and directories |

Permissions are added addressably. The installer preserves other ACLs, does not restrict already granted permissions, and does not bypass prohibitions. Check access to parent directories, DLLs, existing files without inheritance, and absence of unnecessary access to keys. See documentation [sc.exe create](https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/sc-create), [icacls](https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/icacls), and [service accounts](https://learn.microsoft.com/en-us/windows-server/identity/ad-ds/manage/understand-service-accounts).

## SCM Contract

On startup, the service reports `StartPending`. After local telemetry starts, Franzfer reports `Running` and accepts Stop and Shutdown. The application loop connects to Kafka later, so the SCM status alone does not confirm route readiness. [SCM handler](https://learn.microsoft.com/en-us/windows/win32/services/service-control-handler-function) transitions the service to `StopPending` and signals the application loop. Upon completion, the loop releases the journal and locks, and the service reports `Stopped`. Execution errors are reported as service code 1. Operation completion depends on network timeouts and task volume. The SCM timeout of 60 seconds does not guarantee forced termination within this period.

Before release to the test environment, verify access rights, stop during transmission, OS reload with unfinished task, and occupied destination name. Compare hashes and number of deliveries before and after. Module tests `cargo test --locked -p franzfer-agent --bin franzfer windows::tests` do not register the service.

## Audit identity

On Windows the audit implementation records the SID from the journal owner's process token. It reads [TokenUser](https://learn.microsoft.com/en-us/windows/win32/api/securitybaseapi/nf-securitybaseapi-gettokeninformation) with query-only access and [converts the SID to text](https://learn.microsoft.com/en-us/windows/win32/api/sddl/nf-sddl-convertsidtostringsida). If lookup fails, the operation fails. A live IPC operation records the service account that executed it. It does not authenticate the human who placed the request. Restrict write access to the private control directory and keep an external operator log.

Older builds used the user name in audit records. Before upgrading, reconcile any unfinished operations on the original version. A request previously bound to a user name cannot be resumed as a SID by reusing the same request ID. Preserve the journal and investigate conflicts instead of changing its audit rows.

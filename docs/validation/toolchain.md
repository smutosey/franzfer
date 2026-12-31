# Franzfer · environment inventory D0.1

[Plan D0 and R1](../../plan/start.md) · [Rust Stack](../stack.md)

Screenshot before creating Cargo workspace. By `git rev-parse --short HEAD` the original commit is `2454c26`. In `git status --short` at the time of check, untracked project documents and `.gitignore` were already present. The working copy was not cleaned. As part of inventory, components were not installed.

| Verification and source | Windows | Linux in WSL2, Ubuntu distribution |
|---|---|---|
| OS and architecture, Win32_OperatingSystem and RuntimeInformation.OSArchitecture, in WSL `uname -smr` and `/etc/os-release` | Windows 11 Pro Insider Preview 10.0.26320 x64 | Ubuntu 26.04.1 LTS, kernel 6.18.58.1-microsoft-standard-WSL2 x86_64 |
| Local volumes from Win32_LogicalDisk with DriveType=3 and `df -T /` | C, D, E, G — NTFS. Project on C. During check, 218518560768 bytes are free on C | Root filesystem ext4. Working copy on Windows disk does not verify ext4 properties |
| `rustc -Vv`, `cargo -V`, `rustup show active-toolchain` | No command was found through Get-Command for preparing R1.1 | Unavailable in session `sh -lc` |
| C/C++ toolchain and linker | `vswhere` finds Build Tools 2019 version 16.11.34601.136, MSVC 14.29.30133 with x64 cl.exe. SDK 10.0.19041.0 with x64 kernel32.lib. cl is not found in the regular shell. | `ld --version` gives GNU ld 2.46. The command `cc --version` is unavailable |
| `cmake --version`, `protoc --version` | Not found in PATH. CMake from Build Tools output full path: 3.20.21032501-MSVC_2 | Both commands are unavailable |
| `pkg-config --version`, `pkg-config --modversion openssl`, check `/usr/include/openssl/ssl.h` | TLS-dependencies were not verified | pkg-config is not available, header at the specified path is not available |
| `docker version` with output containing only versions | CLI 29.10.2. Server version not received | CLI 29.1.3. Server version not received |

Unavailability of a command in a session does not prove its absence on disk. Checks of connectivity to industrial systems, a standalone Linux host, Kubernetes, and container startup in D0.1 were not performed.

## Post-inventory preparation

- The executor R1.1 prepares a local Rust toolchain from a coordinated rustup distribution and verifies linking on the available profile. Data from this snapshot relates to the state **before** preparation.
- Executors R1.2 and R1.4 use the Visual Studio developer environment with SDK and CMake. For WSL, a synchronized Ubuntu package source with a C/C++ compiler, pkg-config, CMake, and headers of the selected TLS library is required. For R2, a fixed protoc distribution is required.
- The local test environment owner and executor R1.3 verify Docker Engine availability and isolated containers. The target environment owner provides a separate test environment for verifying OS, volume, and TLS properties. The specific responsible party for this test environment is not specified.

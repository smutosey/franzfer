# Local security review

[Build evidence](../../benchmarks/k61.md) · [Scope and limitations](../../plan/optional-validation.md) · [GitHub workflow](../../.github/workflows/ci.yml)

This was a short defensive review of the local workspace. No active testing of deployed infrastructure, secrets or production ACLs was performed.

## Findings and checks

| Area | Finding or action |
|---|---|
| TLS and initialization | [Initialization](../../crates/franzfer-agent/src/main.rs) previously omitted the shared [mounted-file check](../../crates/franzfer-agent/src/settings.rs) before [creating the journal](../../crates/franzfer-agent/src/storage.rs). Init now runs it before acquiring directory locks. The [CLI test](../../crates/franzfer-agent/tests/cli.rs) covers missing files. The [Unix settings test](../../crates/franzfer-agent/src/settings/tests.rs) covers projected secrets pointing inside another managed root. Keep the parent directories private to prevent subsequent path substitution. |
| Kafka and metrics | [Kafka configuration](../../crates/franzfer-agent/src/kafka.rs) selects SSL with a CA, client certificate and key. [Overrides](../../crates/franzfer-agent/src/kafka/options.rs) use a closed list. [Configuration](../../crates/franzfer-agent/src/config.rs) restricts the monitoring listener to loopback. These checks do not verify broker ACLs. |
| CI and exported files | [CI](../../.github/workflows/ci.yml) requests read access to repository contents, uses commit-pinned actions, does not persist checkout credentials and references no deployment secrets. See [GitHub secure use](https://docs.github.com/en/actions/reference/security/secure-use). The export check looked for PEM private-key headers, common GitHub tokens, AWS access key IDs and local build directories. No matches were found. Pattern matching cannot prove that all sensitive values are absent. |
| Dependencies | [cargo-deny 0.22.3](https://github.com/EmbarkStudios/cargo-deny/releases/tag/0.22.3) returned `advisories ok` for `cargo deny --locked --all-features check advisories` with its default policy and [RustSec data](https://github.com/RustSec/advisory-db/tree/3231c6234257742c4c9db43aa07cf9eaad7f9279). This covers the workspace [lockfile](../../Cargo.lock) at review time. It does not establish safety of vendored changes, system libraries, images or future builds. |

## Deployment checks

- Restrict private keys to the service account and any explicitly required read-only group. The path checks alone cannot prove exclusive ownership. On Windows review inherited ACLs on the service binary, configuration, state, control directory and keys. The [installer](../../deploy/windows/install.ps1) grants service access. It cannot certify that other principals have no access. See the [ACL table](../../deploy/windows/README.md) and [IPC checks](../../crates/franzfer-agent/src/control.rs).
- Do not populate the optional storage Secret for Kafka-only deployments. [The chart](../../deploy/helm/franzfer/templates/workload.yaml) uses `envFrom` if enabled. Supply a dedicated minimal Secret. [Worker filtering](../../crates/franzfer-agent/src/supervisor.rs) is not a substitute for limiting the contents of the Secret.
- [Package checksums](../ci.md) identify the locally tested bytes. Authenticate the distribution channel before trusting a package. This review does not certify production readiness.

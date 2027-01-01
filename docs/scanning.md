# File selection for sending

The [zero-byte input policy](empty-files.md) controls whether a Kafka sender publishes empty files or leaves them in place. Use a temporary name and an atomic rename for all files.

By default, the sender reads only the top level `exchange`. To send from subdirectories, add the following fields to the sender configuration. In [the example with multiple processes](../deploy/examples/routes.toml) they can be placed in the existing `[instances.send_reports]` section.

```toml
scan_recursive = true
include_suffixes = [".enc"]
include_regex = 'DOC_[0-9]{8}_[0-9]+\.enc'
```

For a route with one sender in Bash the same parameters are set through the environment.

```sh
export FRANZFER__SCAN_RECURSIVE=true
export FRANZFER__INCLUDE_SUFFIXES='[".enc"]'
export FRANZFER__INCLUDE_REGEX='DOC_[0-9]{8}_[0-9]+\.enc'
```

For a specific sender in a group, use **instead of global variables** the prefix of the selected instance.

```sh
export FRANZFER__INSTANCES__SEND_REPORTS__SCAN_RECURSIVE=true
export FRANZFER__INSTANCES__SEND_REPORTS__INCLUDE_SUFFIXES='[".enc"]'
export FRANZFER__INSTANCES__SEND_REPORTS__INCLUDE_REGEX='DOC_[0-9]{8}_[0-9]+\.enc'
```

The environment overrides TOML on startup. The extensions array is passed in JSON. In PowerShell, for example, use `$env:FRANZFER__SCAN_RECURSIVE = 'true'`. See [environment parsing and priority tests](../crates/franzfer-agent/src/settings.rs).

## Daily capture window by UTC

By default, the sender can pick up new files at any time. A sender using `mode = "kafka_only"` supports one daily window. To limit pickup to 22:30 through 06:00 UTC, add the following settings to the sender section.

```toml
capture_window_utc = "22:30-06:00"
```

For one sender in Bash

```sh
export FRANZFER__CAPTURE_WINDOW_UTC=22:30-06:00
```

For one instance in a group in Bash or PowerShell

```sh
export FRANZFER__INSTANCES__SEND_REPORTS__CAPTURE_WINDOW_UTC=22:30-06:00
```

```powershell
$env:FRANZFER__INSTANCES__SEND_REPORTS__CAPTURE_WINDOW_UTC = '22:30-06:00'
```

[Format](../crates/franzfer-agent/src/config.rs) must be strictly `HH:MM-HH:MM`, hours from 00 to 23, minutes from 00 to 59. The starting minute is included in the window, the ending minute is excluded. In this example, capture is allowed at 22:30 and 05:59, and paused from 06:00 to 22:30. The agent uses the current system clock time in UTC. Local time zone, days of the week, and cron expressions are not supported. Identical boundaries and an empty string cause a configuration error. To return to continuous operation, remove the parameter from TOML and the environment and restart the agent with the same journal. A repeated `init` is not required.

The [sender](../crates/franzfer-agent/src/send.rs) checks the window before selecting each batch and again after the scan, before recording the capture. If the window closes during the scan, the files stay in `exchange`. The agent finishes any batch already recorded even outside the window. Recovery of earlier transfers, targeted retries and [reading Kafka receipts](../crates/franzfer-agent/src/main.rs) remain available at all times.

The window allows capture on each pass. The exact start time depends on `scan_interval_ms` and the sender's current activity. If the interval between passes is longer than the window, the agent may skip it. A single run `run --once` outside the window processes prior tasks and terminates normally upon idle condition, without waiting for the window to open.

## How files are selected

- From `site/day/DOC_20261231_1.enc` the receiver sees only `DOC_20261231_1.enc`. Subdirectories remain with the sender. The mask is applied to the entire filename without path. By default, case sensitivity is enabled.
- If both filters are specified, a match with one of the suffixes **and** a match with the expression is required. An empty array disables suffix checking. To disable the regular expression, remove the field. An empty expression, syntax error, and exceeding limits result in a load failure.
- Uses Rust `regex` syntax. When porting a mask from another regex engine, verify compatibility on sample names. For example, `[0-9]+` accepts only ASCII digits. In the [configuration loader](../crates/franzfer-agent/src/config.rs), the template length is limited to 1024 bytes, with `size_limit` and `dfa_size_limit` each set to 1 MiB.
- Names starting with a dot, files ending with `.tmp` and `.part` are skipped. Publish the final file atomically renamed in the same directory. Do not modify it or reuse its name while it is being processed.

## Conditions for safe traversal

Use a trusted directory without nested mountings or links, on the same filesystem as `state/spool`. Grant write permission only to the sender and file provider. Do not move or delete subdirectories during operation or recovery. Path checks do not protect against simultaneous malicious substitution of directories. [Filesystem checks](../crates/franzfer-agent/src/fs.rs) disallow symbolic links and Windows reparse points in received paths. The sender rejects input files with multiple hard links.

When recursion is enabled, [sender](../crates/franzfer-agent/src/send.rs) first collects paths of matching files without reading their content. Two matching names, equal after `to_lowercase()`, halt traversal upon the first new capture. Assign unique names to files or split streams by output directory paths. The check covers one traversal. File arrivals at different times and name-comparison rules specific to a particular filesystem require unique names from the sender.

A [recursive scan](../crates/franzfer-agent/src/send.rs) permits up to 32 subdirectory levels, 65,536 entries including skipped ones, and 16 MiB of total path lengths excluding dot-prefixed entries. Exceeding a limit stops the scan before any new capture. Reduce the directory tree or split the input between routes before retrying. Flat scans stream directory entries.

The capture group is limited to a single source directory for correct synchronization with the disk. The full path is stored in the [journal](../crates/franzfer-state/src/transfers.rs). Upon restart, the sender completes earlier claims, even if filters have changed or recursion has been disabled. If, after a failure, both the source and captured files exist in spool, automatic recovery stops for operator verification. Scenarios are tested in `scan_tests` in [scan_tests.rs](../crates/franzfer-agent/src/send/scan_tests.rs). Integrity guarantees for the journal itself depend on the [selected mode](state-backends.md).

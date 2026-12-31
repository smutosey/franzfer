//! Resolve one immutable snapshot before checking ownership or starting children.
use crate::{config::Config, fs};
use anyhow::{Context, Result, bail, ensure};
use std::{collections::BTreeMap, path::Path};
use toml::{Table, Value};

pub struct Instance {
    pub name: String,
    pub config: Config,
    pub snapshot: String,
}

pub fn load(path: &Path) -> Result<Vec<Instance>> {
    let raw = if path == Path::new("@env") {
        String::new()
    } else {
        std::fs::read_to_string(path)?
    };
    let mut vars = BTreeMap::new();
    for (key, value) in std::env::vars_os() {
        let Some(key) = key.to_str().and_then(|k| k.strip_prefix("FRANZFER__")) else {
            continue;
        };
        ensure!(
            vars.insert(
                key.to_ascii_lowercase(),
                value
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("invalid UTF-8 in override"))?
            )
            .is_none(),
            "ambiguous environment override"
        );
    }
    resolve(&raw, vars)
}

fn merge(base: &mut Table, fields: Table) {
    for (k, v) in fields {
        match (base.get_mut(&k), v) {
            (Some(Value::Table(a)), Value::Table(b)) => merge(a, b),
            (_, v) => {
                base.insert(k, v);
            }
        }
    }
}

fn table<'a>(parent: &'a mut Table, key: &str) -> Result<&'a mut Table> {
    parent
        .entry(key)
        .or_insert_with(|| Value::Table(Table::new()))
        .as_table_mut()
        .context("expected configuration table")
}

fn apply(target: &mut Table, key: &str, raw: &str) -> Result<()> {
    ensure!(!key.is_empty(), "empty override name");
    if let Some((block, field)) = key.split_once("__") {
        ensure!(
            !field.is_empty() && !field.contains("__"),
            "invalid override path"
        );
        match block {
            "consumer" | "producer" => {
                table(target, block)?.insert(field.replace('_', "."), raw.into());
            }
            "store" | "observability" => apply(table(target, block)?, field, raw)?,
            _ => bail!("unknown override section"),
        }
        return Ok(());
    }
    let val = match key {
        "recipients" => {
            // Going through serde_json::Value would silently keep the last
            // duplicate id or capability field of a recipient.
            let recipients: Vec<crate::config::Recipient> = serde_json::from_str(raw)
                .map_err(|_| anyhow::anyhow!("invalid recipients JSON"))?;
            Value::try_from(recipients).map_err(|_| anyhow::anyhow!("invalid recipients array"))?
        }
        "include_suffixes" | "valkey_seeds" | "valkey_nodes" => {
            let values: Vec<String> = serde_json::from_str(raw)
                .map_err(|_| anyhow::anyhow!("expected JSON array of strings"))?;
            Value::Array(values.into_iter().map(Value::String).collect())
        }
        "producer" | "consumer" | "store" | "observability" => {
            bail!("specify individual options in this section")
        }
        "archive_local"
        | "scan_recursive"
        | "receipts"
        | "skip_empty_files"
        | "move_on_delivery"
        | "process_durability"
        | "kafka_group_assignment"
        | "valkey_aof"
        | "allow_volatile_state"
        | "histograms" => Value::Boolean(raw.parse().context("expected true or false")?),
        "revision"
        | "partitions"
        | "max_parts"
        | "spool_quota"
        | "projection_disk_mib"
        | "offsets_history_files"
        | "memory_idle_release_secs"
        | "valkey_active_retention_secs"
        | "valkey_history_ttl_secs"
        | "s3_threshold"
        | "sample_per_mille"
        | "receipt_batch_files"
        | "receive_batch_records"
        | "capture_batch_files" => Value::Integer(raw.parse().context("expected integer")?),
        k if ["_bytes", "_ms", "_kib", "_workers"]
            .iter()
            .any(|s| k.ends_with(s)) =>
        {
            Value::Integer(raw.parse().context("expected integer")?)
        }
        _ => Value::String(raw.into()),
    };
    target.insert(key.into(), val);
    Ok(())
}

fn default_value(t: &mut Table, key: &str, v: impl Into<Value>) {
    t.entry(key).or_insert_with(|| v.into());
}

fn standard(t: &mut Table) -> Result<()> {
    if t.get("journal_backend").and_then(Value::as_str) == Some("valkey") {
        ensure!(
            t.contains_key("valkey_active_retention_secs")
                && t.contains_key("valkey_history_ttl_secs"),
            "set valkey_active_retention_secs and valkey_history_ttl_secs for standard Valkey"
        );
    }
    for (key, v) in [
        ("revision", 1),
        ("partitions", 1),
        ("chunk_bytes", 524288),
        ("max_record_bytes", 786432),
        ("max_file_bytes", 5368709120_i64),
        ("max_parts", 10240),
        ("reserve_free_bytes", 67108864),
        ("spool_quota", 12884901888),
    ] {
        default_value(t, key, v);
    }
    default_value(t, "mode", "kafka_only");
    let receiver = t.contains_key("recipient");
    if receiver
        && !["archive_local", "process_durability"]
            .iter()
            .any(|k| t.get(*k).and_then(Value::as_bool) == Some(true))
    {
        default_value(t, "move_on_delivery", true);
    }
    for (field, properties, n) in [
        (
            "kafka_fetch_backoff_ms",
            &["fetch.queue.backoff.ms"][..],
            10_i64,
        ),
        (
            "kafka_fetch_partition_kib",
            &["fetch.message.max.bytes", "max.partition.fetch.bytes"][..],
            4160,
        ),
    ] {
        if !properties
            .iter()
            .any(|k| t.get("consumer").and_then(|v| v.get(*k)).is_some())
        {
            default_value(t, field, n);
        }
    }
    Ok(())
}

/// Kubernetes projects keys via symlinks. Compare their real destinations
/// against every managed root before opening either network connection.
pub fn check_tls_mounts<'a>(
    configs: impl Iterator<Item = &'a Config> + Clone,
    kafka: bool,
) -> Result<()> {
    if !kafka && !configs.clone().any(|c| c.valkey_ca.is_some()) {
        return Ok(());
    }
    let roots = configs
        .clone()
        .flat_map(Config::managed_roots)
        .map(Path::canonicalize)
        .collect::<std::io::Result<Vec<_>>>()
        .context("cannot resolve managed directory")?;
    for path in configs.flat_map(|c| {
        kafka
            .then(|| c.kafka_tls_paths())
            .into_iter()
            .flatten()
            .chain(c.valkey_ca.as_deref())
    }) {
        let target = path.canonicalize().context("cannot resolve TLS path")?;
        ensure!(target.is_file(), "expected TLS file");
        for root in &roots {
            fs::separate(&target, root).context("TLS path resolves inside managed data")?;
        }
    }
    Ok(())
}

fn resolve(raw: &str, vars: BTreeMap<String, String>) -> Result<Vec<Instance>> {
    let mut root = toml::from_str::<Table>(raw).map_err(|e| {
        anyhow::anyhow!("invalid TOML near byte {}", e.span().map_or(0, |s| s.start))
    })?;
    let multi = root.contains_key("instances")
        || root.contains_key("defaults")
        || vars.keys().any(|k| k.starts_with("instances__"));
    let mut named = BTreeMap::<String, Table>::new();
    let mut common = Table::new();
    for (key, value) in vars {
        if let Some(rest) = key.strip_prefix("instances__") {
            let (id, field) = rest.split_once("__").context("missing instance field")?;
            apply(named.entry(id.to_owned()).or_default(), field, &value)?;
        } else {
            apply(&mut common, &key, &value)?;
        }
    }
    let (defaults, entries) = if multi {
        let defaults = root
            .remove("defaults")
            .unwrap_or(Value::Table(Table::new()));
        let mut entries = root
            .remove("instances")
            .unwrap_or(Value::Table(Table::new()));
        ensure!(
            root.is_empty(),
            "manifest accepts only defaults and instances"
        );
        if raw.trim().is_empty() {
            for id in named.keys() {
                table(entries.as_table_mut().context("invalid instances")?, id)?;
            }
        }
        let (Value::Table(defaults), Value::Table(entries)) = (defaults, entries) else {
            bail!("invalid defaults or instances")
        };
        (defaults, entries)
    } else {
        (
            Table::new(),
            Table::from_iter([("default".to_string(), Value::Table(root))]),
        )
    };
    ensure!(
        (1..=64).contains(&entries.len()),
        "expected 1..64 instances"
    );
    let mut instances = Vec::new();
    for (id, entry) in entries {
        ensure!(
            !id.is_empty()
                && id.len() <= 64
                && !id.contains("__")
                && id
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_'),
            "invalid instance name"
        );
        let mut t = defaults.clone();
        let Value::Table(fields) = entry else {
            bail!("invalid instance")
        };
        merge(&mut t, fields);
        merge(&mut t, common.clone());
        if let Some(fields) = named.remove(&id) {
            merge(&mut t, fields);
        }
        let profile = t.remove("profile");
        match profile.as_ref().and_then(Value::as_str) {
            Some("standard") => standard(&mut t)?,
            Some("legacy") => {}
            None if profile.is_none() => {
                if multi || raw.trim().is_empty() {
                    standard(&mut t)?
                }
            }
            _ => bail!("unknown configuration profile"),
        }
        let snapshot =
            toml::to_string(&t).map_err(|_| anyhow::anyhow!("invalid configuration types"))?;
        ensure!(snapshot.len() <= 1024 * 1024, "configuration too large");
        let config = Config::parse(&snapshot).with_context(|| format!("invalid instance {id}"))?;
        instances.push(Instance {
            name: id,
            config,
            snapshot,
        });
    }
    ensure!(named.is_empty(), "override for unknown instance");
    for (i, current) in instances.iter().enumerate() {
        let a = &current.config;
        for previous in &instances[..i] {
            let b = &previous.config;
            ensure!(
                a.monitor.is_none() || a.monitor != b.monitor,
                "duplicate monitor endpoint"
            );
            if a.route == b.route && (a.cluster == b.cluster || a.bootstrap == b.bootstrap) {
                ensure!(a.recipient != b.recipient, "duplicate route owner");
                a.validate_peer(b).with_context(|| {
                    format!(
                        "incompatible route instances {} and {}",
                        previous.name, current.name
                    )
                })?;
            }
            a.check_tls_outside(b)?;
            b.check_tls_outside(a)?;
            for x in a.managed_roots() {
                for y in b.managed_roots() {
                    fs::separate(x, y)?;
                }
            }
        }
    }
    Ok(instances)
}

#[cfg(test)]
mod tests;

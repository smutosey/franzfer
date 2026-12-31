//! A closed set of performance knobs. Never forward arbitrary properties to
//! librdkafka, even for validation (some properties load native plugins).
use super::{ClientConfig, Config, coordinator};
use anyhow::{Result, anyhow, bail, ensure};
use std::collections::{BTreeMap, BTreeSet};

// librdkafka 2.16 rd_kafka_msg_max_wire_size counts the key and
// RD_KAFKAP_MESSAGE_V2_MAX_OVERHEAD (five i32 varints, one i64 and attributes).
// max_record_bytes covers only the encoded value. KFTP sends no Kafka headers.
fn message_limit(c: &Config, out: &mut ClientConfig) -> Result<u32> {
    const EXTRA: usize = size_of::<franzfer_core::protocol::Id>() + 5 * 5 + 10 + 1;
    const DEFAULT: u32 = 1_000_000;
    ensure!(
        c.max_record_bytes <= 1_000_000_000 - EXTRA,
        "max_record_bytes plus Kafka key and record overhead exceeds librdkafka message.max.bytes"
    );
    let bytes = (c.max_record_bytes + EXTRA) as u32;
    if bytes > DEFAULT {
        out.set("message.max.bytes", bytes.to_string());
    }
    Ok(bytes.max(DEFAULT))
}

pub fn validate_options(c: &Config) -> Result<()> {
    // Validate against the linked library (notably optional compression
    // codecs) without opening a network connection or echoing user values.
    producer(c, ClientConfig::new())?
        .create_native_config()
        .map_err(|_| anyhow!("librdkafka rejected [producer] options, check codec support"))?;
    consumer(c, ClientConfig::new())?
        .create_native_config()
        .map_err(|_| anyhow!("librdkafka rejected [consumer] options"))?;
    Ok(())
}

pub(super) fn producer(c: &Config, mut out: ClientConfig) -> Result<ClientConfig> {
    message_limit(c, &mut out)?;
    out.set("linger.ms", "0")
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "30000")
        .set("compression.type", "none");
    apply(&mut out, &c.producer, Role::Producer)?;
    ensure!(
        number(&out, "message.timeout.ms", 30000) > number(&out, "linger.ms", 0),
        "message.timeout.ms must exceed linger.ms"
    );
    if out.get("queue.buffering.max.kbytes").is_some() {
        ensure!(
            number(&out, "queue.buffering.max.kbytes", 0) as usize
                >= c.max_record_bytes.div_ceil(1024),
            "producer queue must hold at least one max_record_bytes record"
        );
    }
    Ok(out)
}

pub(super) fn consumer(c: &Config, mut out: ClientConfig) -> Result<ClientConfig> {
    let message_max = message_limit(c, &mut out)?;
    coordinator::configure(&mut out)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error");
    apply(&mut out, &c.consumer, Role::Consumer)?;
    for (name, legacy, setting, default) in [
        (
            "queued.max.messages.kbytes",
            "kafka_prefetch_kib",
            c.kafka_prefetch_kib,
            Some(16384),
        ),
        (
            "fetch.queue.backoff.ms",
            "kafka_fetch_backoff_ms",
            c.kafka_fetch_backoff_ms,
            Some(1000),
        ),
        (
            "fetch.message.max.bytes",
            "kafka_fetch_partition_kib",
            c.kafka_fetch_partition_kib.map(|kib| kib * 1024),
            None,
        ),
    ] {
        if out.get(name).is_some() {
            ensure!(
                setting.is_none(),
                "configure only one of {legacy} and [consumer] {name}"
            );
        } else if let Some(value) = setting.or(default)
            && (name != "fetch.message.max.bytes" || c.recipient.is_some())
        {
            out.set(name, value.to_string());
        }
    }
    // Match librdkafka's implicit fetch.max.bytes, including when a single
    // record exceeds its default 50 MiB. It raises receive.message.max.bytes
    // automatically to allow for the Fetch response framing.
    let implicit = (number(&out, "queued.max.messages.kbytes", 16384) * 1024)
        .min(50 * 1024 * 1024)
        .max(message_max);
    let fetch_max = number(&out, "fetch.max.bytes", implicit);
    ensure!(
        fetch_max >= message_max,
        "fetch.max.bytes must be at least {message_max} to cover message.max.bytes"
    );
    ensure!(
        number(&out, "fetch.min.bytes", 1) <= fetch_max,
        "fetch.min.bytes exceeds effective fetch.max.bytes"
    );
    Ok(out)
}

fn number(config: &ClientConfig, key: &str, default: u32) -> u32 {
    config
        .get(key)
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[derive(Clone, Copy)]
enum Role {
    Producer,
    Consumer,
}

fn apply(out: &mut ClientConfig, values: &BTreeMap<String, String>, role: Role) -> Result<()> {
    use Role::*;
    let mut seen = BTreeSet::new();
    for (raw, value) in values {
        let key = match raw.as_str() {
            "queue.buffering.max.ms" => "linger.ms",
            "compression.codec" => "compression.type",
            "delivery.timeout.ms" => "message.timeout.ms",
            "max.in.flight" => "max.in.flight.requests.per.connection",
            "max.partition.fetch.bytes" => "fetch.message.max.bytes",
            "fetch.max.wait.ms" => "fetch.wait.max.ms",
            key => key,
        };
        let range = |min: u32, max: u32| {
            value
                .parse::<u32>()
                .is_ok_and(|n| (min..=max).contains(&n) && n.to_string() == *value)
        };
        let valid = match (role, key) {
            (_, "client.id") => {
                (1..=128).contains(&value.len())
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            }
            (_, "socket.keepalive.enable" | "socket.nagle.disable") => {
                matches!(value.as_str(), "true" | "false")
            }
            (_, "socket.send.buffer.bytes" | "socket.receive.buffer.bytes") => {
                range(0, 100_000_000)
            }
            (Producer, "linger.ms") => range(0, 1000),
            (Producer, "message.timeout.ms" | "request.timeout.ms") => range(1, 900_000),
            (Producer, "max.in.flight.requests.per.connection") => range(1, 5),
            (Producer, "batch.num.messages") => range(1, 1_000_000),
            (Producer, "batch.size") => range(1, 64 * 1024 * 1024),
            // Enough for one full large-file ChunkWindow.
            (Producer, "queue.buffering.max.messages") => range(16, i32::MAX as u32),
            (Producer, "queue.buffering.max.kbytes") => range(16384, 1048576),
            (Producer, "compression.type") => {
                matches!(value.as_str(), "none" | "lz4" | "snappy" | "gzip" | "zstd")
            }
            (Consumer, "fetch.message.max.bytes") => range(1024, 64 * 1024 * 1024),
            (Consumer, "fetch.queue.backoff.ms") => range(1, 1000),
            (Consumer, "queued.max.messages.kbytes") => range(1, 262144),
            (Consumer, "queued.min.messages") => range(1, 10_000_000),
            (Consumer, "fetch.min.bytes") => range(1, 100_000_000),
            (Consumer, "fetch.max.bytes") => range(1_000_000, 256 * 1024 * 1024),
            (Consumer, "fetch.wait.max.ms") => range(0, 5000),
            _ => {
                let section = match role {
                    Producer => "producer",
                    Consumer => "consumer",
                };
                let hint = if key.len() <= 100
                    && key.bytes().all(|b| b.is_ascii_lowercase() || b == b'.')
                {
                    key
                } else {
                    "<invalid name>"
                };
                bail!("unsupported or protected [{section}] property {hint}");
            }
        };
        ensure!(valid, "invalid Kafka value for {key}");
        ensure!(
            seen.insert(key),
            "duplicate Kafka property via alias for {key}"
        );
        out.set(key, value);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> String {
        let dir = std::env::temp_dir();
        include_str!("../../../../deploy/examples/franzfer.toml")
            .replace(
                "/srv/franzfer",
                dir.to_str().unwrap().trim_end_matches(['/', '\\']),
            )
            .replace('\\', "/")
    }

    #[test]
    fn message_budget_includes_kftp_key_and_kafka_record_framing() -> Result<()> {
        let mut c = Config::parse(&sample())?;
        for (value, limit) in [
            (786432, None),
            (999_948, None),
            (999_949, Some("1000001")),
            (2 * 1024 * 1024, Some("2097204")),
            (999_999_948, Some("1000000000")),
        ] {
            c.max_record_bytes = value;
            validate_options(&c)?;
            let p = producer(&c, ClientConfig::new())?;
            let r = consumer(&c, ClientConfig::new())?;
            assert_eq!(p.get("message.max.bytes"), limit);
            assert_eq!(r.get("message.max.bytes"), limit);
            assert_eq!(r.get("fetch.max.bytes"), None);
        }
        for value in [999_999_949, usize::MAX] {
            c.max_record_bytes = value;
            assert!(validate_options(&c).is_err());
        }
        Ok(())
    }

    #[test]
    fn fetch_budget_tracks_large_records_even_with_a_small_queue() -> Result<()> {
        let mut c = Config::parse(&sample())?;
        c.max_record_bytes = 64 * 1024 * 1024;
        c.kafka_prefetch_kib = Some(1);
        let limit = c.max_record_bytes + 52;
        c.consumer
            .insert("fetch.min.bytes".into(), limit.to_string());
        validate_options(&c)?;
        c.consumer
            .insert("fetch.max.bytes".into(), (limit - 1).to_string());
        c.consumer.remove("fetch.min.bytes");
        assert!(validate_options(&c).is_err());
        c.consumer
            .insert("fetch.max.bytes".into(), limit.to_string());
        validate_options(&c)?;
        Ok(())
    }

    #[test]
    fn properties_are_scoped_and_do_not_change_storage_identity() -> Result<()> {
        let raw = sample();
        let base = Config::parse(&raw)?;
        let cfg = Config::parse(&format!(
            r#"{raw}
            [producer]
            "client.id" = "packages.out"
            "queue.buffering.max.ms" = "2"
            "delivery.timeout.ms" = "60000"
            "max.in.flight" = "5"
            "compression.codec" = "none"
            [consumer]
            "client.id" = "packages.in"
            "fetch.max.wait.ms" = "20"
            "max.partition.fetch.bytes" = "4259840"
            "fetch.queue.backoff.ms" = "10"
            "queued.max.messages.kbytes" = "32768"
        "#
        ))?;
        assert_eq!(cfg.digest()?, base.digest()?);
        let p = producer(&cfg, super::super::settings(&cfg)?)?;
        assert_eq!(p.get("security.protocol"), Some("ssl"));
        assert_eq!(p.get("enable.idempotence"), Some("true"));
        assert_eq!(p.get("acks"), Some("all"));
        assert_eq!(p.get("client.id"), Some("packages.out"));
        assert_eq!(p.get("linger.ms"), Some("2"));
        assert_eq!(p.get("message.timeout.ms"), Some("60000"));
        assert_eq!(p.get("max.in.flight.requests.per.connection"), Some("5"));
        assert_eq!(p.get("queue.buffering.max.ms"), None);
        let r = consumer(&cfg, super::super::settings(&cfg)?)?;
        assert_eq!(r.get("client.id"), Some("packages.in"));
        assert_eq!(r.get("enable.auto.commit"), Some("false"));
        assert_eq!(r.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(r.get("auto.offset.reset"), Some("error"));
        assert_eq!(r.get("fetch.wait.max.ms"), Some("20"));
        assert_eq!(r.get("fetch.message.max.bytes"), Some("4259840"));
        assert_eq!(r.get("fetch.queue.backoff.ms"), Some("10"));
        assert_eq!(r.get("queued.max.messages.kbytes"), Some("32768"));
        Ok(())
    }

    #[test]
    fn reject_unknown_or_protected_properties_without_echoing_values() {
        for key in [
            "bootstrap.servers",
            "security.protocol",
            "ssl.key.location",
            "enable.ssl.certificate.verification",
            "ssl.endpoint.identification.algorithm",
            "plugin.library.paths",
            "sasl.password",
            "acks",
            "request.required.acks",
            "enable.idempotence",
            "message.send.max.retries",
            "message.max.bytes",
            "retries",
            "delivery.report.only.error",
            "group.id",
            "enable.auto.commit",
            "enable.auto.offset.store",
            "auto.commit.enable",
            "auto.offset.reset",
            "socket.timeout.ms",
            "retry.backoff.ms",
            "debug",
            "unknown",
        ] {
            let map = BTreeMap::from([(key.into(), "sensitive_value".into())]);
            for role in [Role::Producer, Role::Consumer] {
                let error = apply(&mut ClientConfig::new(), &map, role).unwrap_err();
                assert!(error.to_string().contains("protected"));
                assert!(!error.to_string().contains("sensitive_value"));
            }
        }
    }

    #[test]
    fn reject_unsafe_sizes_role_mismatch_and_partial_numbers() {
        let raw = sample();
        for (section, key, value) in [
            ("producer", "max.in.flight", "6"),
            ("producer", "linger.ms", "030"),
            ("producer", "batch.size", "32foo"),
            ("producer", "queue.buffering.max.kbytes", "1024"),
            ("producer", "fetch.max.bytes", "16777216"),
            ("consumer", "fetch.min.bytes", "16777217"),
            ("consumer", "queued.max.messages.kbytes", "262145"),
            ("consumer", "fetch.max.wait.ms", "5001"),
            ("consumer", "client.id", "bad id"),
            ("consumer", "compression.type", "none"),
        ] {
            assert!(
                Config::parse(&format!("{raw}\n[{section}]\n\"{key}\"=\"{value}\"")).is_err(),
                "{key}"
            );
        }
        assert!(Config::parse(&format!("{raw}\n[producer]\n\"linger.ms\"=10")).is_err());
        assert!(
            Config::parse(&format!(
                "{raw}\n[producer]\n\"linger.ms\"=\"10\"\n\"message.timeout.ms\"=\"10\""
            ))
            .is_err()
        );
    }

    #[test]
    fn reject_duplicate_aliases_and_legacy_definitions() {
        let raw = sample();
        for (legacy, key, val) in [
            (
                "kafka_fetch_partition_kib",
                "max.partition.fetch.bytes",
                "1024",
            ),
            ("kafka_prefetch_kib", "queued.max.messages.kbytes", "1"),
            ("kafka_fetch_backoff_ms", "fetch.queue.backoff.ms", "1"),
        ] {
            assert!(
                Config::parse(&format!(
                    "{legacy}=1\n{raw}\n[consumer]\n\"{key}\"=\"{val}\""
                ))
                .is_err()
            );
        }
        assert!(
            Config::parse(&format!(
                "{raw}\n[producer]\n\"linger.ms\"=\"0\"\n\"queue.buffering.max.ms\"=\"1\""
            ))
            .is_err()
        );
    }

    #[test]
    fn legacy_per_partition_limit_is_receiver_only() -> Result<()> {
        let mut c = Config::parse(&format!("kafka_fetch_partition_kib=4160\n{}", sample()))?;
        let sender = consumer(&c, ClientConfig::new())?;
        assert_eq!(sender.get("fetch.message.max.bytes"), None);
        c.recipient = Some("archive".into());
        let receiver = consumer(&c, ClientConfig::new())?;
        assert_eq!(receiver.get("fetch.message.max.bytes"), Some("4259840"));
        Ok(())
    }
}

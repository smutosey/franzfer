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
fn kafka_tls_files_stay_outside_managed_directories_offline() -> Result<()> {
    let raw = sample();
    let c = Config::parse(&raw)?;
    let root = c.exchange.parent().unwrap();
    let archive = root.join("archive");
    let raw = format!(
        "sender_archive_dir = '{}'\n{raw}",
        archive.to_string_lossy()
    );
    Config::parse(&raw)?;
    let key = c.private_key.to_string_lossy();
    for path in [
        PathBuf::from("hidden_test_key"),
        #[cfg(windows)]
        PathBuf::from("/srv/franzfer/certs/hidden_test_key"),
        #[cfg(windows)]
        PathBuf::from("C:hidden_test_key"),
        root.join("certs/../hidden_test_key"),
        c.exchange.join("hidden_test_key"),
        c.state.join("hidden_test_key"),
        archive.join("hidden_test_key"),
    ] {
        let bad = raw.replace(key.as_ref(), &path.to_string_lossy().replace('\\', "/"));
        let error = Config::parse(&bad).err().context("accepted TLS path")?;
        assert!(format!("{error:#}").contains("Kafka TLS"));
        assert!(!format!("{error:#}").contains("hidden_test_key"));
    }
    Ok(())
}

#[test]
fn r3_02_reject_bad_policy_without_echoing_input() -> Result<()> {
    let raw = sample();
    for (bad, expected) in [
        (
            format!("unknown='hidden_test_value'\n{raw}"),
            "invalid configuration",
        ),
        (
            raw.replace("revision = 1", "revision = 0"),
            "invalid revision",
        ),
        (
            raw.replace("kafka = true", "kafka = false"),
            "no common transport",
        ),
        (
            raw.replace("chunk_bytes = 524288", "chunk_bytes = 0"),
            "invalid record budget",
        ),
        (
            raw.replace("id = \"crypto\"", "id = \"archive\""),
            "duplicate recipient",
        ),
    ] {
        let error = Config::parse(&bad)
            .err()
            .context("invalid policy accepted")?;
        assert!(error.to_string().contains(expected), "{error}");
        assert!(!format!("{error:?}").contains("hidden_test_value"));
    }
    Ok(())
}
#[test]
fn r3_02_bootstrap_rejects_embedded_credentials_and_empty_brokers_offline() -> Result<()> {
    let raw = sample();
    let brokers = "host-a:9094, [::1]:9094,127.0.0.1:9094";
    let config = Config::parse(&raw.replace("kafka:9094", brokers))?;
    assert_eq!(config.bootstrap, brokers);
    for bad in [
        "kafka:9094,ssl://user:hidden_test_value@backup:9094",
        "kafka:9094?password=hidden_test_value",
        "kafka:9094#hidden_test_value",
        r"kafka:9094\nhidden_test_value",
        r"kafka:9094\u0000hidden_test_value",
        "kafka:9094, ,backup:9094",
        ",kafka:9094",
        "kafka:9094,",
    ] {
        let error = Config::parse(&raw.replace("kafka:9094", bad))
            .err()
            .context("invalid broker list accepted")?;
        assert_eq!(error.to_string(), "invalid Kafka bootstrap list");
        assert!(!format!("{error:?}").contains("hidden_test_value"));
    }
    Ok(())
}

#[test]
fn r3_02_receipt_free_sqlite_reopen_preserves_policy() -> Result<()> {
    use crate::storage::verify_route;
    use franzfer_state::Journal;

    let root = tempfile::tempdir()?;
    let path = root.path().join("journal.sqlite");
    let raw = format!("receipts=false\n{}", sample());
    let config = Config::parse(&raw)?;
    let journal = Journal::create(&path, "owner")?;
    journal.bind_route(&config.route, config.revision, config.digest()?)?;
    drop(journal);

    let journal = Journal::open(&path, "owner")?;
    for changed in [
        raw.replace("receipts=false", "receipts=true"),
        raw.replace("gateway.key", "replacement.key"),
        raw.replace("kafka:9094", "other:9094"),
    ] {
        let other = Config::parse(&changed)?;
        assert!(verify_route(&other, &journal).is_err());
        verify_route(&config, &journal)?;
    }
    let tuned = Config::parse(&format!("capture_workers=2\nsqlite_cache_kib=512\n{raw}"))?;
    verify_route(&tuned, &journal)?;
    Ok(())
}

#[test]
fn capture_window_is_half_open_and_can_cross_utc_midnight() -> Result<()> {
    let raw = sample();
    let parse = |window: &str| Config::parse(&format!("capture_window_utc='{window}'\n{raw}"));
    let daytime = parse("08:15-08:16")?;
    assert_eq!(daytime.digest()?, Config::parse(&raw)?.digest()?);
    let window = daytime.capture_window_utc.unwrap();
    let start = (8 * 60 + 15) * 60_000;
    assert!(!window.contains(start - 1));
    assert!(window.contains(start));
    assert!(window.contains(start + 59_999));
    assert!(!window.contains(start + 60_000));
    let overnight = parse("23:59-00:01")?.capture_window_utc.unwrap();
    assert!(!overnight.contains(86_340_000 - 1));
    assert!(overnight.contains(86_340_000));
    assert!(overnight.contains(86_400_000));
    assert!(!overnight.contains(86_460_000));
    for bad in [
        "",
        "0:00-11:00",
        "02:00-02:00",
        "24:00-01:00",
        "20:60-00:00",
        "11:00-+1:00",
        "12:00-14:00Z",
        "00:00-10:00,11:00-12:00",
    ] {
        assert!(parse(bad).is_err(), "{bad}");
    }
    let configured = format!("capture_window_utc='11:00-12:00'\n{raw}");
    assert!(Config::parse(&format!("recipient='archive'\n{configured}")).is_err());
    assert!(Config::parse(&configured.replace("kafka_only", "auto")).is_err());
    Ok(())
}

#[test]
fn group_assignment_is_bound_to_a_durable_kafka_receiver() -> Result<()> {
    let s = sample();
    let receiver = format!("recipient='archive'\n{s}");
    let base = Config::parse(&receiver)?;
    assert!(!base.kafka_group_assignment);
    assert!(
        serde_json::to_value(&base)?
            .get("kafka_group_assignment")
            .is_none()
    );
    let disabled = Config::parse(&format!("kafka_group_assignment=false\n{receiver}"))?;
    assert_eq!(disabled.digest()?, base.digest()?);
    let enabled = format!("kafka_group_assignment=true\n{receiver}");
    let group = Config::parse(&enabled)?;
    assert!(group.kafka_group_assignment);
    assert_ne!(group.digest()?, base.digest()?);
    for invalid in [
        format!("kafka_group_assignment=true\n{s}"),
        enabled.replace("kafka_only", "auto"),
        format!("journal_backend='fjall'\n{enabled}"),
        format!("process_durability=true\n{enabled}"),
    ] {
        assert!(Config::parse(&invalid).is_err());
    }
    Ok(())
}

#[test]
fn kafka_capture_requires_either_chunk_capacity_or_inline_space() -> Result<()> {
    let mut c = Config::parse(&sample())?;
    c.max_parts = 2;
    c.max_file_bytes = u64::from(c.chunk_bytes) * 2;
    c.validate()?;
    c.max_file_bytes += 1;
    assert!(c.validate().is_err());
    c.max_parts = 1;
    c.max_file_bytes = u64::from(c.chunk_bytes) + 1;
    c.validate()?;
    c.max_file_bytes = c.max_record_bytes as u64;
    c.validate()?;
    c.max_file_bytes += 1;
    assert!(c.validate().is_err());
    Ok(())
}

#[test]
fn archive_layout_is_optional_and_bound_to_external_storage() -> Result<()> {
    let s = sample();
    let dir = std::env::temp_dir().join("dated-archive");
    let sender = format!("sender_archive_dir='{}'\n{s}", dir.display());
    let flat = Config::parse(&sender)?;
    assert!(serde_json::to_value(&flat)?.get("archive_layout").is_none());
    let dated = format!("archive_layout='utc_ymd'\n{sender}");
    assert_ne!(Config::parse(&dated)?.digest()?, flat.digest()?);
    for invalid in [
        format!("archive_layout='utc_ymd'\n{s}"),
        dated.replace("utc_ymd", "../year"),
        dated.replace("kafka_only", "auto"),
        format!("journal_backend='fjall'\n{dated}"),
    ] {
        assert!(Config::parse(&invalid).is_err());
    }
    Ok(())
}

#[test]
fn r3_09_archive_config() -> Result<()> {
    let s = sample();
    let old = Config::parse(&s)?;
    assert!(
        !serde_json::to_value(&old)?
            .as_object()
            .unwrap()
            .contains_key("archive_local")
    );
    assert_eq!(
        old.digest()?,
        Config::parse(&format!("archive_local=false\n{s}"))?.digest()?
    );
    assert!(Config::parse(&format!("archive_local=true\n{s}")).is_err());
    let local = format!("recipient=\"archive\"\n{s}");
    let on = Config::parse(&format!("archive_local=true\n{local}"))?;
    assert_ne!(on.digest()?, Config::parse(&local)?.digest()?);
    Ok(())
}
#[test]
fn sender_archive_is_optional_and_bound_to_storage() -> Result<()> {
    let s = sample();
    let old = Config::parse(&s)?;
    assert_eq!(old.archive_root(), None);
    let legacy = serde_json::to_value(&old)?;
    assert!(legacy.get("sender_archive_dir").is_none());
    let root = old.state.parent().unwrap();
    let archive = root.join("sent");
    let with_archive = format!("sender_archive_dir='{}'\n{s}", archive.display());
    let mut c = Config::parse(&with_archive)?;
    assert_eq!(c.archive_root(), Some(archive.as_path()));
    let digest = c.digest()?;
    assert_ne!(old.digest()?, digest);
    c.sender_archive_dir = Some(root.join("other"));
    assert_ne!(digest, c.digest()?);
    c.sender_archive_dir = None;
    assert_eq!(old.digest()?, c.digest()?);
    for conflict in [
        "recipient='archive'",
        "process_durability=true",
        "move_on_delivery=true",
        "archive_local=true",
    ] {
        assert!(Config::parse(&format!("{conflict}\n{with_archive}")).is_err());
    }
    for invalid in [
        PathBuf::from("relative"),
        root.to_owned(),
        root.join("state/sent"),
        root.join("EXCHANGE"),
        root.join("other/../sent"),
    ] {
        let raw = format!("sender_archive_dir='{}'\n{s}", invalid.display());
        assert!(Config::parse(&raw).is_err());
    }
    Ok(())
}

#[test]
fn concurrency_is_bounded_and_not_part_of_storage_identity() -> Result<()> {
    let s = sample();
    let base = Config::parse(&s)?;
    assert_eq!(base.capture_workers, 16);
    assert_eq!((base.receive_workers, base.upload_workers), (16, 16));
    assert_eq!(base.s3_part_workers, 1);
    let serial = Config::parse(&format!(
        "capture_workers=1\nreceive_workers=1\nupload_workers=1\n{s}"
    ))?;
    assert_eq!(serial.capture_workers, 1);
    assert_eq!((serial.receive_workers, serial.upload_workers), (1, 1));
    assert_eq!(base.digest()?, serial.digest()?);
    assert_eq!(
        base.digest()?,
        Config::parse(&format!("process_durability=false\n{s}"))?.digest()?
    );
    assert_ne!(
        base.digest()?,
        Config::parse(&format!("process_durability=true\n{s}"))?.digest()?
    );
    assert_eq!(
        (base.capture_batch_files, base.capture_batch_bytes),
        (32, 16 * 1024 * 1024)
    );
    assert_eq!(
        (
            base.receive_batch_bytes,
            base.receive_batch_records,
            base.receive_linger_ms
        ),
        (16 * 1024 * 1024, 64, 12)
    );
    for ms in [0, 100] {
        assert_eq!(
            Config::parse(&format!("receive_linger_ms={ms}\n{s}"))?.digest()?,
            base.digest()?
        );
    }
    assert!(Config::parse(&format!("receive_linger_ms=101\n{s}")).is_err());
    for (field, max) in [
        ("capture_workers", 32),
        ("receive_workers", 32),
        ("upload_workers", 32),
        ("s3_part_workers", 4),
        ("capture_batch_files", 128),
        ("capture_batch_bytes", BATCH_BYTES_LIMIT),
        ("receive_batch_bytes", BATCH_BYTES_LIMIT),
        ("receive_batch_records", 256),
        ("kafka_prefetch_kib", 262144),
        ("kafka_fetch_partition_kib", 65536),
        ("kafka_fetch_backoff_ms", 1000),
    ] {
        for n in [1, max] {
            assert_eq!(
                Config::parse(&format!("{field}={n}\n{s}"))?.digest()?,
                base.digest()?
            );
        }
        for n in [0, max + 1] {
            assert!(Config::parse(&format!("{field}={n}\n{s}")).is_err());
        }
    }
    Ok(())
}

#[test]
fn volatile_state_requires_opt_in() -> Result<()> {
    let s = sample();
    assert_eq!(Config::parse(&s)?.journal_backend, JournalBackend::Sqlite);
    assert!(Config::parse(&format!("journal_backend='fjall'\n{s}")).is_ok());
    for body in [
        "journal_backend='offsets'",
        "journal_backend='valkey'\nvalkey_address='127.0.0.1:6379'\nvalkey_aof=false",
    ] {
        assert!(Config::parse(&format!("{body}\n{s}")).is_err());
        assert!(Config::parse(&format!("{body}\nallow_volatile_state=true\n{s}"))?.volatile());
    }
    assert!(Config::parse(&format!("journal_backend='valkey'\n{s}")).is_err());
    for addr in [
        "remote.example:6379",
        "192.0.2.1:6379",
        "tls://remote.example:6380",
    ] {
        assert!(
            Config::parse(&format!(
                "journal_backend='valkey'\nvalkey_address='{addr}'\n{s}"
            ))
            .is_err()
        );
    }
    let remote = format!(
        "journal_backend='valkey'\nvalkey_address='tls://remote.example:6380'\nvalkey_ca='/etc/example.pem'\n{s}"
    );
    assert_eq!(Config::parse(&remote).is_ok(), cfg!(feature = "valkey-tls"));
    Ok(())
}
#[test]
fn valkey_discovery_preserves_route_identity_and_isolates_credentials() -> Result<()> {
    let raw = format!("journal_backend='valkey'\n{}", sample());
    let single = Config::parse(&format!("valkey_address='127.0.0.1:6379'\n{raw}"))?;
    let nodes = "valkey_nodes=['127.0.0.1:6379', '127.0.0.1:6380']";
    let cluster = Config::parse(&format!("valkey_seeds=['127.0.0.1:6379']\n{nodes}\n{raw}"))?;
    let sentinel = Config::parse(&format!(
        "valkey_seeds=['127.0.0.1:26379']\nvalkey_sentinel_master='m-01'\n\
         valkey_sentinel_password_env='SENTINEL_KEY'\nvalkey_password_env='DATA_KEY'\n{nodes}\n{raw}"
    ))?;
    assert_eq!(single.digest()?, cluster.digest()?);
    assert_eq!(single.digest()?, sentinel.digest()?);
    let d = sentinel.valkey_discovery("owner", Some("data"), Some("monitor"));
    assert_eq!(d.namespace, "owner");
    assert_eq!(d.sentinel, Some("m-01"));
    assert_eq!(d.sentinel_password, Some("monitor"));
    assert_eq!(d.password, Some("data"));
    assert!(
        cluster
            .valkey_discovery("owner", None, None)
            .sentinel
            .is_none()
    );
    Ok(())
}

#[test]
fn valkey_discovery_rejects_mixed_modes_and_untrusted_endpoints() {
    let raw = sample();
    let seeds = "valkey_seeds=['127.0.0.1:6379']";
    let nodes = "valkey_nodes=['127.0.0.1:6379']";
    let both = format!("{seeds}\n{nodes}");
    assert!(Config::parse(&format!("{both}\n{raw}")).is_err());
    for fields in [
        seeds.into(),
        nodes.into(),
        format!("valkey_address='127.0.0.1:6379'\n{both}"),
        "valkey_address='127.0.0.1:6379'\nvalkey_nodes=[]".into(),
        format!("valkey_seeds=['/tmp/valkey.sock']\n{nodes}"),
        format!("valkey_nodes=['192.0.2.1:6379']\n{seeds}"),
        format!(
            "valkey_nodes=['tls://remote.example:6379']\n{seeds}\nvalkey_ca='/etc/example.pem'"
        ),
        format!("valkey_sentinel_password_env='PASSWORD'\n{both}"),
        format!("valkey_sentinel_master='bad master'\n{both}"),
        format!(
            "valkey_sentinel_master='m'\nvalkey_sentinel_password_env='FRANZFER__PASSWORD'\n{both}"
        ),
    ] {
        assert!(
            Config::parse(&format!("journal_backend='valkey'\n{fields}\n{raw}")).is_err(),
            "{fields}"
        );
    }
    let tls =
        "valkey_seeds=['tls://remote.example:6380']\nvalkey_nodes=['tls://remote.example:6380']";
    let config = format!("journal_backend='valkey'\n{tls}\n{raw}");
    assert!(Config::parse(&config).is_err());
    let c = Config::parse(&raw).expect("valid example");
    let tls_config = |path: &std::path::Path| format!("valkey_ca='{}'\n{config}", path.display());
    assert!(Config::parse(&tls_config(&c.exchange.join("ca.pem"))).is_err());
    assert!(Config::parse(&tls_config(std::path::Path::new("ca.pem"))).is_err());
    assert_eq!(
        Config::parse(&tls_config(&c.ca)).is_ok(),
        cfg!(feature = "valkey-tls")
    );
}

#[test]
fn move_is_bound_to_receiver_storage() -> Result<()> {
    let s = sample();
    assert!(Config::parse(&format!("move_on_delivery=true\n{s}")).is_err());
    let r = format!("recipient='archive'\n{s}");
    let enabled = format!("move_on_delivery=true\n{r}");
    assert_ne!(
        Config::parse(&r)?.digest()?,
        Config::parse(&enabled)?.digest()?
    );
    assert_eq!(
        Config::parse(&r)?.digest()?,
        Config::parse(&format!("move_on_delivery=false\n{r}"))?.digest()?
    );
    for conflict in ["archive_local", "process_durability"] {
        assert!(Config::parse(&format!("{conflict}=true\n{enabled}")).is_err());
    }
    Ok(())
}

#[test]
fn r3_02_policy() {
    let s = sample();
    let c = Config::parse(&s).unwrap();
    assert!(c.kafka() && !c.use_s3(12));
    let err = Config::parse(&format!("password = \"TOP_SECRET\"\n{s}"))
        .err()
        .unwrap();
    assert!(!err.to_string().contains("TOP_SECRET"));
    for b in [
        s.replace("revision = 1", "revision = 0"),
        s.replace("crypto", "archive"),
        s.replace("kafka_only", "s3_only"),
        s.replace("/exchange", "/state"),
        s.replace("chunk_bytes = 524288", "chunk_bytes = 0"),
    ] {
        assert!(Config::parse(&b).is_err());
    }
    let hybrid = s
        .replace("kafka_only", "auto")
        .replace("s3 = false", "s3 = true")
        + r#"
[store]
profile="lab"
prefix="files"
endpoint="https://s3:9000"
region="us-east-1"
bucket="lab"
ca="ca.pem"
access_env="FRANZFER_ID"
secret_env="FRANZFER_KEY"
"#;
    assert!(Config::parse(&hybrid).is_err());
    let res = Config::parse(&format!("s3_threshold=42\n{hybrid}"));
    assert_eq!(res.is_ok(), cfg!(feature = "s3"));
    if let Ok(c) = res {
        assert!(!c.use_s3(41));
        assert!(c.use_s3(42));
    }
}

#[test]
fn optional_receipts_preserve_existing_journals_and_reject_mixed_routes() -> Result<()> {
    let raw = sample();
    let old = Config::parse(&raw)?;
    let explicit = Config::parse(&format!("receipts=true\n{raw}"))?;
    assert!(old.receipts);
    assert_eq!(old.digest()?, explicit.digest()?);
    assert!(serde_json::to_value(&old)?.get("receipts").is_none());
    let off = Config::parse(&format!("receipts=false\n{raw}"))?;
    assert!(!off.receipts);
    assert_ne!(off.digest()?, old.digest()?);
    assert!(off.validate_peer(&old).is_err());
    for extra in [
        "receipt_batch_files=2\nrecipient='archive'",
        "process_durability=true",
        "journal_backend='fjall'",
    ] {
        assert!(Config::parse(&format!("receipts=false\n{extra}\n{raw}")).is_err());
    }
    Ok(())
}

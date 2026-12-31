use super::*;
fn example() -> String {
    include_str!("../../../../deploy/examples/routes.toml").replace(
        "/srv/franzfer",
        &std::env::temp_dir().to_string_lossy().replace('\\', "/"),
    )
}
fn opts(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn r3_02_manifest_checks_effective_kafka_contract() -> Result<()> {
    let raw = example();
    for (field, value, reason) in [
        ("revision", "2", "revision mismatch"),
        ("sender", "another", "sender mismatch"),
        ("partitions", "2", "partition mismatch"),
        (
            "recipients",
            r#"[{"id":"archive","kafka":true,"s3":false},{"id":"extra","kafka":true,"s3":false}]"#,
            "recipient mismatch",
        ),
        ("max_parts", "10239", "receiver limits"),
        ("max_file_bytes", "1048576", "receiver limits"),
        ("max_record_bytes", "700000", "receiver limits"),
    ] {
        let key = format!("instances__receive_reports__{field}");
        let error = resolve(&raw, opts(&[(&key, value)]))
            .err()
            .context("incompatible route accepted")?;
        assert!(format!("{error:#}").contains(reason), "{field}: {error:#}");
    }
    let compatible = opts(&[
        ("instances__receive_reports__max_record_bytes", "1000000"),
        ("instances__receive_reports__chunk_bytes", "262144"),
        ("instances__send_reports__max_parts", "20000"),
        ("instances__send_reports__revision", "2"),
        ("instances__receive_reports__revision", "2"),
        (
            "instances__send_reports__recipients",
            r#"[{"id":"extra","kafka":true,"s3":false},{"id":"archive","kafka":true,"s3":false}]"#,
        ),
        (
            "instances__receive_reports__recipients",
            r#"[{"id":"archive","kafka":true,"s3":false},{"id":"extra","kafka":true,"s3":false}]"#,
        ),
    ]);
    assert_eq!(resolve(&raw, compatible)?.len(), 4);
    Ok(())
}

#[test]
fn r3_02_recipient_overrides_reject_ambiguous_json_without_echo() -> Result<()> {
    for value in [
        r#"[{"id":"hidden_test_value","id":"archive","kafka":true,"s3":false}]"#,
        r#"[{"id":"archive","kafka":false,"kafka":true,"s3":false}]"#,
        r#"[{"id":"archive","kafka":true,"s3":false,"unknown":"hidden_test_value"}]"#,
    ] {
        let error = resolve(&example(), opts(&[("recipients", value)]))
            .err()
            .context("ambiguous JSON accepted")?;
        assert_eq!(error.to_string(), "invalid recipients JSON");
        assert!(!format!("{error:?}").contains("hidden_test_value"));
    }
    Ok(())
}
#[test]
fn valkey_discovery_overrides_survive_worker_snapshot() -> Result<()> {
    let raw = example().replace("receipts = false", "receipts = true");
    let mut vars = opts(&[
        ("journal_backend", "valkey"),
        ("valkey_active_retention_secs", "86400"),
        ("valkey_history_ttl_secs", "172800"),
        ("valkey_seeds", r#"["127.0.0.1:6379"]"#),
        ("valkey_nodes", r#"["127.0.0.1:6379","127.0.0.1:6380"]"#),
        (
            "instances__send_reports__valkey_seeds",
            r#"["localhost:26379"]"#,
        ),
        ("instances__send_reports__valkey_sentinel_master", "main"),
        (
            "instances__send_reports__valkey_sentinel_password_env",
            "MONITOR_PASSWORD",
        ),
    ]);
    let instances = resolve(&raw, vars.clone())?;
    for instance in &instances {
        let c = Config::parse(&instance.snapshot)?;
        assert_eq!(c.valkey_nodes.len(), 2);
        if instance.name == "send_reports" {
            assert_eq!(c.valkey_seeds, ["localhost:26379"]);
            assert_eq!(c.valkey_sentinel_master.as_deref(), Some("main"));
            assert_eq!(
                c.valkey_sentinel_password_env.as_deref(),
                Some("MONITOR_PASSWORD")
            );
        } else {
            assert_eq!(c.valkey_seeds, ["127.0.0.1:6379"]);
            assert!(c.valkey_sentinel_password_env.is_none());
        }
    }
    vars.insert("valkey_nodes".into(), r#"["hidden_value",1]"#.into());
    let error = resolve(&raw, vars).err().context("accepted untyped node")?;
    assert!(!format!("{error:#}").contains("hidden_value"));
    Ok(())
}

#[test]
fn memory_limits_and_external_history_are_typed_and_isolated() -> Result<()> {
    let raw = example().replace("receipts = false", "receipts = true");
    let normal = resolve(&raw, opts(&[]))?;
    let small = resolve(&raw, opts(&[("sqlite_cache_kib", "512")]))?;
    assert_eq!(normal[0].config.digest()?, small[0].config.digest()?);
    assert_eq!(small[0].config.sqlite_cache_kib, Some(512));
    for field in [
        "offsets_history_files",
        "valkey_active_retention_secs",
        "valkey_history_ttl_secs",
    ] {
        assert!(resolve(&raw, opts(&[(field, "15")])).is_err());
    }
    let mut v = opts(&[
        ("journal_backend", "valkey"),
        ("valkey_address", "127.0.0.1:6379"),
        ("valkey_active_retention_secs", "86400"),
    ]);
    assert!(resolve(&raw, v.clone()).is_err());
    v.insert("valkey_history_ttl_secs".into(), "172800".into());
    assert_eq!(
        resolve(&raw, v.clone())?[0].config.valkey_history_ttl_secs,
        Some(172800)
    );
    v.insert("projection_disk_mib".into(), "32".into());
    assert!(resolve(&raw, v).is_err());
    let offset = resolve(
        &raw,
        opts(&[
            ("journal_backend", "offsets"),
            ("allow_volatile_state", "true"),
            ("offsets_history_files", "0"),
        ]),
    )?;
    assert_eq!(offset[0].config.offsets_history_files, Some(0));
    Ok(())
}

#[test]
fn standard_profile_and_typed_precedence() -> Result<()> {
    let all = resolve(
        &example(),
        opts(&[
            ("receive_workers", "7"),
            ("instances__receive_reports__receive_workers", "3"),
            ("instances__receive_reports__receipts", "true"),
            ("instances__send_reports__receipts", "true"),
            ("instances__receive_reports__receipt_batch_files", "24"),
            ("instances__receive_reports__kafka_group_assignment", "true"),
            ("producer__linger_ms", "4"),
            ("consumer__max_partition_fetch_bytes", "2100000"),
            ("observability__histograms", "false"),
            ("instances__send_reports__scan_recursive", "true"),
            ("instances__send_reports__skip_empty_files", "true"),
            ("instances__send_reports__capture_window_utc", "23:00-01:00"),
            ("instances__send_reports__include_regex", r"[a-z]+\.zip"),
            (
                "instances__send_reports__include_suffixes",
                r#"[".secure", ".zip"]"#,
            ),
        ]),
    )?;
    assert_eq!(all.len(), 4);
    for item in all {
        let c = item.config;
        assert_eq!(
            c.receive_workers,
            if item.name == "receive_reports" { 3 } else { 7 }
        );
        assert_eq!(c.producer["linger.ms"], "4");
        assert_eq!(c.receipts, item.name.ends_with("_reports"));
        assert_eq!(c.kafka_fetch_partition_kib, None);
        assert_eq!(c.kafka_fetch_backoff_ms, Some(10));
        assert_eq!(c.move_on_delivery, c.recipient.is_some());
        assert_eq!(c.kafka_group_assignment, item.name == "receive_reports");
        assert_eq!(
            c.receipt_batch_files,
            (item.name == "receive_reports").then_some(24)
        );
        let snapshot = Config::parse(&item.snapshot)?;
        assert_eq!(c.digest()?, snapshot.digest()?);
        if item.name == "send_reports" {
            assert_eq!(c.include_suffixes, [".secure", ".zip"]);
            assert!(c.scan_recursive);
            assert!(c.skip_empty_files && snapshot.skip_empty_files);
            let window = snapshot.capture_window_utc.unwrap();
            assert!(window.contains(0));
            assert!(!window.contains(3_600_000));
            let filter = c.include_regex.unwrap();
            assert!(filter.is_match("report.zip"));
            assert!(!filter.is_match("123report.zip"));
            assert!(!filter.is_match("report.zip.part"));
        } else {
            assert!(!c.scan_recursive && c.include_regex.is_none());
            assert!(c.capture_window_utc.is_none());
        }
    }
    Ok(())
}
#[test]
fn archive_layout_override_is_scoped_to_one_receiver() -> Result<()> {
    let key = "instances__receive_packages__archive_layout";
    for item in resolve(&example(), opts(&[(key, "utc_ymd")]))? {
        let config = Config::parse(&item.snapshot)?;
        assert_eq!(
            config.archive_layout.is_some(),
            item.name == "receive_packages"
        );
    }
    assert!(resolve(&example(), opts(&[(key, "../unsafe")])).is_err());
    Ok(())
}

#[test]
fn sender_archive_override_is_scoped_and_exclusive() -> Result<()> {
    let raw = example();
    let root = std::env::temp_dir();
    let sent = root.join("sent reports");
    let key = "instances__send_reports__sender_archive_dir";
    let all = resolve(&raw, opts(&[(key, sent.to_str().unwrap())]))?;
    for item in all {
        let expected = (item.name == "send_reports").then_some(sent.as_path());
        assert_eq!(item.config.sender_archive_dir.as_deref(), expected);
        let snapshot = Config::parse(&item.snapshot)?;
        assert_eq!(snapshot.sender_archive_dir.as_deref(), expected);
    }
    for conflict in [
        "packages/outgoing",
        "packages/receiver",
        "packages/archive/sub",
    ] {
        let dir = root.join(conflict);
        assert!(resolve(&raw, opts(&[(key, dir.to_str().unwrap())])).is_err());
    }
    let other = "instances__send_packages__sender_archive_dir";
    let path = sent.to_str().unwrap();
    assert!(resolve(&raw, opts(&[(key, path), (other, path)])).is_err());
    assert!(resolve(&raw, opts(&[("sender_archive_dir", path)])).is_err());
    Ok(())
}

#[test]
fn reject_unsafe_combinations_and_typos() {
    let raw = example().replace("receipts = false", "receipts = true");
    for (k, v) in [
        ("instances__typo__state", "/somewhere"),
        ("instances__send_packages__monitor", "127.0.0.1:9702"),
        ("instances__send_reports__route", "packages"),
        ("poll_timeout_ms", "0"),
        ("receive_workers", "x"),
        ("receive_worker", "4"),
        ("producer__acks", "0"),
        ("consumer__enable_auto_commit", "true"),
        ("archive_local", "yes"),
        ("instances__receive_reports__kafka_group_assignment", "yes"),
        ("instances__receive_reports__receipt_batch_files", "0"),
        ("instances__receive_reports__receipt_batch_files", "129"),
        ("instances__send_reports__receipt_batch_files", "24"),
        ("scan_recursive", "yes"),
        ("instances__send_reports__skip_empty_files", "yes"),
        ("instances__receive_reports__skip_empty_files", "true"),
        ("instances__send_reports__capture_window_utc", "bad"),
        ("include_regex", ""),
        ("include_regex", "abc)|(?:xyz"),
        ("include_regex", "a{9999999}"),
    ] {
        assert!(resolve(&raw, opts(&[(k, v)])).is_err(), "{k}");
    }
    assert!(
        resolve(
            &example().replace("/reports/incoming", "/packages/archive/sub"),
            opts(&[])
        )
        .is_err()
    );
}
#[test]
fn preserve_flat_legacy_and_enable_standard() -> Result<()> {
    let raw = include_str!("../../../../deploy/examples/franzfer.toml").replace(
        "/srv/franzfer",
        &std::env::temp_dir().to_string_lossy().replace('\\', "/"),
    );
    let standard = resolve(&raw, opts(&[("profile", "standard")]))?
        .remove(0)
        .config;
    assert_eq!(standard.capture_batch_bytes, 16 << 20);
    assert_eq!(standard.receive_batch_bytes, 16 << 20);
    let explicit = resolve(
        &raw,
        opts(&[
            ("profile", "standard"),
            ("capture_batch_bytes", "33554432"),
            ("capture_workers", "4"),
            ("capture_batch_files", "48"),
        ]),
    )?
    .remove(0)
    .config;
    assert_eq!(explicit.capture_batch_bytes, 32 << 20);
    assert_eq!(explicit.capture_batch_files, 48);
    assert_eq!(explicit.capture_workers, 4);
    assert_eq!(explicit.digest()?, standard.digest()?);
    assert_eq!(Config::parse(&raw)?.capture_batch_bytes, 16 << 20);
    let raw = format!("recipient='archive'\n{raw}");
    let old = resolve(&raw, opts(&[]))?.remove(0).config;
    assert_eq!(old.digest()?, Config::parse(&raw)?.digest()?);
    assert!(!old.move_on_delivery);
    let new = resolve(&raw, opts(&[("profile", "standard")]))?
        .remove(0)
        .config;
    assert!(new.move_on_delivery);
    assert_eq!(new.kafka_fetch_partition_kib, Some(4160));
    Ok(())
}
#[test]
fn disk_projection_is_opt_in_and_does_not_change_storage_identity() -> Result<()> {
    let raw = include_str!("../../../../deploy/examples/franzfer.toml").replace(
        "/srv/franzfer",
        &std::env::temp_dir().to_string_lossy().replace('\\', "/"),
    );
    assert!(resolve(&raw, opts(&[("projection_disk_mib", "16")])).is_err());
    let valkey = format!("journal_backend='valkey'\nvalkey_address='127.0.0.1:6379'\n{raw}");
    assert!(resolve(&valkey, opts(&[("projection_disk_mib", "16")])).is_err());
    let raw = format!("journal_backend='fjall'\n{raw}");
    let base = Config::parse(&raw)?;
    assert!(base.projection_disk_mib.is_none());
    for value in ["16", "65536"] {
        let c = resolve(&raw, opts(&[("projection_disk_mib", value)]))?
            .remove(0)
            .config;
        assert_eq!(c.projection_disk_mib, Some(value.parse()?));
        assert_eq!(c.digest()?, base.digest()?);
    }
    for value in ["15", "65537", "128MB"] {
        assert!(resolve(&raw, opts(&[("projection_disk_mib", value)])).is_err());
    }
    Ok(())
}

#[test]
fn tls_overrides_cannot_use_another_instances_data() -> Result<()> {
    let raw = example();
    let root = std::env::temp_dir();
    for (field, dir) in [
        (
            "instances__receive_packages__private_key",
            "reports/outgoing",
        ),
        ("instances__send_reports__certificate", "packages/archive"),
        ("instances__send_reports__ca", "packages/receiver"),
    ] {
        let path = root.join(dir).join("hidden_test_key");
        let error = resolve(&raw, opts(&[(field, path.to_str().unwrap())]))
            .err()
            .context("accepted TLS path under another instance")?;
        assert!(format!("{error:#}").contains("Kafka TLS"));
        assert!(!format!("{error:#}").contains("hidden_test_key"));
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn projected_secret_must_resolve_outside_every_instance() -> Result<()> {
    use std::{fs, os::unix::fs::symlink};
    let dir = tempfile::tempdir()?;
    let raw = include_str!("../../../../deploy/examples/routes.toml")
        .replace("/srv/franzfer", dir.path().to_str().unwrap());
    let items = resolve(&raw, BTreeMap::new())?;
    let configs = || items.iter().map(|item| &item.config);
    for root in configs().flat_map(Config::managed_roots) {
        fs::create_dir_all(root)?;
    }
    let certs = dir.path().join("certs");
    fs::create_dir_all(certs.join("..version"))?;
    symlink("..version", certs.join("..data"))?;
    for name in [
        "ca.pem",
        "gateway.pem",
        "gateway.key",
        "archive.pem",
        "archive.key",
    ] {
        fs::write(certs.join("..version").join(name), [])?;
        symlink(Path::new("..data").join(name), certs.join(name))?;
    }
    check_tls_mounts(configs(), true)?;
    let key = certs.join("..version/archive.key");
    fs::remove_file(&key)?;
    assert!(check_tls_mounts(configs(), true).is_err());
    let misplaced = dir.path().join("reports/outgoing/hidden_test_key");
    fs::write(&misplaced, [])?;
    symlink(misplaced, key)?;
    let error = check_tls_mounts(configs(), true).expect_err("accepted misplaced secret");
    assert!(format!("{error:#}").contains("resolves inside"));
    assert!(!format!("{error:#}").contains("hidden_test_key"));
    // An offline status request can open Valkey without Kafka credentials.
    check_tls_mounts(configs(), false)?;
    let mut c = items.into_iter().next().unwrap().config;
    c.valkey_ca = Some(certs.join("archive.key"));
    c.exchange = dir.path().join("reports/outgoing");
    assert!(check_tls_mounts(std::iter::once(&c), false).is_err());
    Ok(())
}

#[test]
fn environment_only_route() -> Result<()> {
    let root = std::env::temp_dir();
    let cfg = resolve(
        "",
        opts(&[
            ("route", "envtest"),
            ("cluster", "lab"),
            ("bootstrap", "localhost:9094"),
            ("sender", "gateway"),
            ("recipient", "archive"),
            ("storage_id", "local"),
            ("ca", root.join("ca.pem").to_str().unwrap()),
            ("certificate", root.join("client.pem").to_str().unwrap()),
            ("private_key", root.join("client.key").to_str().unwrap()),
            (
                "recipients",
                r#"[{"id":"archive","kafka":true,"s3":false}]"#,
            ),
            ("exchange", root.join("in").to_str().unwrap()),
            ("state", root.join("state").to_str().unwrap()),
        ]),
    )?;
    assert!(cfg[0].config.move_on_delivery);
    Ok(())
}

#[test]
fn receipts_override_reaches_every_worker_snapshot() -> Result<()> {
    let raw = example().replace("receipts = false", "receipts = true");
    let mixed = opts(&[("instances__send_reports__receipts", "false")]);
    let err = resolve(&raw, mixed).err().context("mixed return channel")?;
    assert!(format!("{err:#}").contains("route receipts mismatch"));
    let all = resolve(&raw, opts(&[("receipts", "false")]))?;
    for item in all {
        assert!(!item.config.receipts);
        assert!(!Config::parse(&item.snapshot)?.receipts);
    }
    Ok(())
}

use super::*;

#[test]
fn log_line_includes_terminator_in_same_write() {
    #[derive(Default)]
    struct Pipe(Vec<Vec<u8>>);
    impl Write for Pipe {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.push(data.to_vec());
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut pipe = Pipe::default();
    write_line(&mut pipe, r#"{"event":"published"}"#.into());
    assert_eq!(pipe.0.len(), 1);
    assert_eq!(pipe.0[0], b"{\"event\":\"published\"}\n");
}

fn config() -> Config {
    toml::from_str(include_str!("../../../../deploy/examples/franzfer.toml")).unwrap()
}

#[test]
fn topology_separates_members_and_never_uses_directories() {
    let mut c = config();
    c.route = "packages".into();
    c.cluster = "dc1".into();
    c.sender = "node".into();
    c.recipient = None;
    c.storage_id = "alpha".into();
    c.state = "/private/token".into();
    let producer = Identity::new(&c).topology();
    assert!(producer.contains("source=\"dc1/packages/producer/node/alpha\""));
    assert!(producer.contains("target=\"dc1/franzfer.v1.data.packages\""));
    assert!(!producer.contains("private"));
    assert_eq!(
        producer
            .matches("franzfer_expected_subscription_info{")
            .count(),
        c.recipients.len()
    );
    c.recipient = Some("archive".into());
    let first = Identity::new(&c).topology();
    c.observability.instance = Some("beta".into());
    let second = Identity::new(&c).topology();
    for graph in [&first, &second] {
        assert!(graph.contains("source=\"dc1/franzfer.v1.data.packages\""));
        assert!(graph.contains("group=\"franzfer.v1.packages.archive\""));
        assert!(!graph.contains("expected_subscription"));
    }
    assert!(first.contains("target=\"dc1/packages/consumer/archive/alpha\""));
    assert!(second.contains("target=\"dc1/packages/consumer/archive/beta\""));
    c.recipient = Some("crypto".into());
    assert!(
        Identity::new(&c)
            .topology()
            .contains("group=\"franzfer.v1.packages.crypto\"")
    );
}

#[test]
fn disabling_receipts_removes_only_the_producers_group() {
    let mut c = config();
    c.receipts = true;
    let enabled = Identity::new(&c).topology();
    let group = "franzfer.v1.receipts.packages.gateway";
    assert!(enabled.contains(group));
    c.receipts = false;
    let disabled = Identity::new(&c).topology();
    assert!(!disabled.contains(group));
    for metric in [
        "franzfer_route_info{",
        "franzfer_edge_info{",
        "franzfer_edge_files_total{",
    ] {
        assert!(
            disabled
                .lines()
                .any(|line| line.starts_with(metric) && line.contains("group=\"\""))
        );
    }
    assert!(disabled.contains("group=\"franzfer.v1.packages.archive\""));
    c.recipient = Some("archive".into());
    assert_eq!(Identity::new(&c).group, "franzfer.v1.packages.archive");
}

#[test]
fn number_of_edges_is_bounded_even_for_large_configurations() {
    let mut c = config();
    c.recipient = None;
    c.recipients = (0..1000)
        .map(|n| crate::config::Recipient {
            id: format!("r{n}"),
            kafka: true,
            s3: false,
        })
        .collect();
    let graph = Identity::new(&c).topology();
    assert_eq!(
        graph
            .matches("franzfer_expected_subscription_info{")
            .count(),
        MAX_EXPECTED
    );
    assert_eq!(graph.matches("franzfer_edge_info{").count(), 1);
    assert!(graph.contains("franzfer_subscriptions_omitted 872\n"));
}

#[test]
fn options_reject_unknown_fields_public_collectors_and_unsafe_labels() {
    for s in [
        "otlp='192.0.2.1:4318'",
        "otlp='127.0.0.1:0'",
        "instance='illegal\"label'",
        "sample_per_mille=1001",
        "file='/private/token'",
    ] {
        assert!(
            toml::from_str::<Options>(s).is_err()
                || toml::from_str::<Options>(s).unwrap().validate().is_err()
        );
    }
    let valid: Options =
        toml::from_str("instance='local-1'\nlog_format='json'\notlp='[::1]:4318'").unwrap();
    valid.validate().unwrap();
}

#[test]
fn no_raw_causes_in_json_or_accidental_path_labels() {
    let mut c = config();
    c.exchange = "/private/token".into();
    c.bootstrap = "internal-password".into();
    let rt = Runtime {
        identity: Identity::new(&c),
        options: Options {
            log_format: Format::Json,
            ..Default::default()
        },
        tx: None,
    };
    let (reason, action) = classify(&anyhow::anyhow!("s3/private/token"));
    let line = rt.line(
        "error",
        "paused",
        Some([7; 16]),
        json!({"reason":reason,"action":action}),
    );
    assert!(!line.contains("private"));
    assert!(!line.contains("internal-password"));
    let json: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(json["trace_id"], hex::encode([7; 16]));
    assert_eq!(json["trace_id"], json["transfer_id"]);
    assert!(!rt.identity.topology().contains(&hex::encode([7; 16])));
}

#[test]
fn r6_03_stale_gauges_never_look_like_a_current_sample() {
    assert_eq!(recent_value(315, 300, 15, 0), "0");
    assert_eq!(recent_value(330, 300, 30, 4096), "4096");
    for (current, sampled, limit) in [(1, 0, 15), (299, 300, 30), (316, 300, 15), (331, 300, 30)] {
        assert_eq!(recent_value(current, sampled, limit, 0), "NaN");
    }
}

#[test]
fn unknown_lag_never_looks_like_zero() {
    let mut msg = json!({"topics":{"data":{"partitions":{"-1":{"consumer_lag":999},"0":{"consumer_lag":7,"fetchq_cnt":2},"1":{"consumer_lag":3,"fetchq_cnt":4}}}}});
    assert_eq!(kafka_queue(&msg), (Some(10), 6));
    msg["topics"]["data"]["partitions"]["1"]["consumer_lag"] = json!(-1);
    assert_eq!(kafka_queue(&msg), (None, 6));
    assert_eq!(kafka_queue(&json!({})), (None, 0));
}

#[test]
fn saturated_queue_drops_without_waiting() {
    let (tx, rx) = mpsc::channel(1);
    let rt = Runtime {
        identity: Identity::new(&config()),
        options: Options::default(),
        tx: Some(tx),
    };
    let start = DROPPED.load(Relaxed);
    for _ in 0..100 {
        rt.span([1; 16], "delivered", None, None);
    }
    assert_eq!(rx.len(), 1);
    assert!(DROPPED.load(Relaxed) >= start + 99);
}
